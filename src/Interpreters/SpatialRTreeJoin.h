#pragma once

#include <span>

#include <Core/Block.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <mutex>
#include <Common/ThreadPool_fwd.h>

/// Warning in boost::geometry during template strategy substitution.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunused-parameter"
#include <boost/geometry.hpp>
#pragma clang diagnostic pop

#include <boost/geometry/geometries/box.hpp>
#include <boost/geometry/geometries/point_xy.hpp>
#include <boost/geometry/index/rtree.hpp>

namespace DB
{

/// IJoin implementation that accelerates spatial predicate joins using an R-tree
/// index on the right-side geometry (WKB) column.
///
/// Activated by chooseJoinAlgorithm() when all of the following hold:
///   - INNER JOIN with a single ON clause and no equijoin keys
///   - The entire ON condition is a WASM spatial predicate (isSpatialPredicate() == true)
///   - The predicate takes exactly 2 arguments (one from each side)
///
/// Build phase  (addBlockToJoin): scans raw WKB bytes from the right geometry column,
///   extracts axis-aligned bounding boxes without constructing geometry objects, and
///   inserts them into a bgi::rtree.
///
/// Probe phase  (joinBlock): for each left row, queries the rtree for bbox candidates,
///   assembles a candidate block of left×right pairs, then evaluates the mixed join
///   expression (the original WASM predicate) for an exact spatial check. Only
///   matching rows are emitted. No WASM call is made for pairs eliminated by bbox.
///
/// Limitations:
///   - INNER JOIN only (getNonJoinedBlocks returns nullptr)
///   - Both predicate arguments must resolve to a WKB String column, either directly
///     or through geometry-preserving wrappers (assumeNotNull, readWKB*). Arguments
///     computed by anything else — st_expand_col(b, c), or a natively-typed geo
///     column the bbox scanner cannot read as bytes — fall back to cross join.
///   - WKB geometry types 1-7 (Point/LineString/Polygon/Multi*/GeometryCollection)
class SpatialRTreeJoin : public IJoin
{
public:
    SpatialRTreeJoin(std::shared_ptr<TableJoin> table_join_, SharedHeader right_header_, double bbox_expand_ = 0.0);
    ~SpatialRTreeJoin() override;

    std::string getName() const override { return "SpatialRTreeJoin"; }
    std::string getAlgorithm() const override { return "SPATIAL_RTREE"; }
    const TableJoin & getTableJoin() const override { return *table_join; }

    /// Parallel join is safe for all kinds.  For RIGHT JOIN the matched bitmap uses
    /// byte-per-row (vector<char>) with relaxed-atomic writes so concurrent probes
    /// from multiple threads can safely mark the same right row as matched.
    bool supportParallelJoin() const override { return true; }

    void initialize(const Block & left_sample_block) override;
    bool addBlockToJoin(const Block & block, size_t num_rows, JoinBuildContext context) override;
    void checkTypesOfKeys(const Block & /*block*/) const override {}

    /// Bulk-load the R-tree from pending_entries once all right-side data is ingested.
    /// Called by FillingRightJoinSideTransform (single thread) before any joinBlock().
    bool hasPostBuildPhase() const override { return true; }
    void runPostBuildPhase() override;

    JoinResultPtr joinBlock(Block block) override;

    size_t getTotalRowCount() const override { return total_right_rows; }
    size_t getTotalByteCount() const override { return total_right_bytes; }

    /// Only the build (right) side is accounted: the R-tree is built from it, while the
    /// probe side streams through `joinBlock` without per-side counters to report.
    StepAnalysisReport getAnalysisReport() const override
    {
        StepAnalysisReport report;
        MetricList right_metrics = joinSideMetrics(total_right_rows, std::nullopt);
        right_metrics.emplace_back(MetricKey::Size, total_right_bytes);
        report.push_back({MetricGroupKey::Right, std::move(right_metrics)});
        return report;
    }
    bool alwaysReturnsEmptySet() const override { return total_right_rows == 0; }

    /// Thread-safe overrides required because supportParallelJoin() = true causes
    /// multiple FillingRightJoinSideTransform instances to call setTotals() concurrently.
    void setTotals(const Block & block) override;
    const Block & getTotals() const override;

    IBlocksStreamPtr getNonJoinedBlocks(
        const Block & left_sample_block,
        const Block & result_sample_block,
        UInt64 max_block_size) const override;

    /// True when this join can actually execute the predicate rooted at `fn`:
    /// both geometry arguments resolve to a WKB String column, and the
    /// bbox-expand argument (if the predicate declares one) is a constant.
    ///
    /// Planning has two decision points and they must agree. JoinStepLogical
    /// discards the cross-join fallback when it commits to an empty-key clause,
    /// so a predicate accepted there and rejected in chooseJoinAlgorithm() is
    /// left with no join algorithm at all. Both call this.
    static bool canUseSpatialPredicate(const ActionsDAG::Node * fn);

    /// Try to identify left/right geometry column names from the spatial predicate
    /// ActionsDAG. Returns false if detection fails (e.g. either argument is wrapped
    /// in a function rather than being a direct column reference).
    /// expand_arg_index: 0-based index of the constant distance argument (-1 = none).
    /// On success, out_bbox_expand is set to the constant value at that index (0.0 if -1).
    static bool identifyGeomColumns(
        const ExpressionActionsPtr & expr,
        const Block & right_hdr,
        String & out_left_col,
        String & out_right_col,
        int expand_arg_index,
        double & out_bbox_expand);

    using BGPoint = boost::geometry::model::d2::point_xy<double>;
    using BGBox   = boost::geometry::model::box<BGPoint>;

    /// Scan raw WKB/EWKB bytes and return the bounding box without constructing
    /// any geometry object. Handles 2D and 3D (Z/M) coordinates, EWKB SRID flag,
    /// ISO WKB 3D type codes (1001-3007), and recursive multi-geometries.
    static BGBox wkbBBox(std::string_view wkb);

protected:
    struct RightPos
    {
        UInt32 block_idx;
        UInt32 row_idx;
    };

    /// Static R-tree bulk-loaded in Hilbert order of the entry centres and stored as flat
    /// arrays (one sort per tree instead of recursive STR partitioning). Query-only after
    /// construction; `query` reports the position of every entry whose box intersects the probe box,
    /// boundaries inclusive.
    class RTree
    {
    public:
        using Entry = std::pair<BGBox, RightPos>;

        RTree() = default;
        /// Builds over the concatenation of `parts`, which may be released afterwards.
        explicit RTree(std::span<const std::vector<Entry>> parts);

        size_t size() const { return positions.size(); }

        template <typename OnHit>
        void query(const BGBox & box, OnHit && on_hit) const
        {
            if (positions.empty())
                return;
            const Rect q = Rect::of(box);
            const size_t root_level = level_offsets.size() - 2;
            if (!nodes[level_offsets[root_level]].intersects(q))
                return;

            /// (level, index within level) of nodes still to visit; depth × fan-out bounds the size.
            std::pair<UInt32, UInt32> stack[kNodeSize * 16];
            size_t top = 0;
            stack[top++] = {static_cast<UInt32>(root_level), 0};
            while (top)
            {
                const auto [level, index] = stack[--top];
                const size_t first = size_t{index} * kNodeSize;
                if (level == 0)
                {
                    const size_t last = std::min(first + kNodeSize, positions.size());
                    if (points_only)
                    {
                        for (size_t i = first; i < last; ++i)
                        {
                            const Point & p = leaf_points[i];
                            if (q.min_x <= p.x && p.x <= q.max_x && q.min_y <= p.y && p.y <= q.max_y)
                                on_hit(positions[i]);
                        }
                    }
                    else
                    {
                        for (size_t i = first; i < last; ++i)
                            if (leaf_rects[i].intersects(q))
                                on_hit(positions[i]);
                    }
                    continue;
                }
                const size_t child_begin = level_offsets[level - 1];
                const size_t child_count = level_offsets[level] - child_begin;
                const size_t last = std::min(first + kNodeSize, child_count);
                for (size_t i = first; i < last; ++i)
                    if (nodes[child_begin + i].intersects(q))
                        stack[top++] = {level - 1, static_cast<UInt32>(i)};
            }
        }

    private:
        struct Rect
        {
            double min_x;
            double min_y;
            double max_x;
            double max_y;

            static Rect of(const BGBox & b)
            {
                return {b.min_corner().x(), b.min_corner().y(), b.max_corner().x(), b.max_corner().y()};
            }

            bool intersects(const Rect & o) const
            {
                return min_x <= o.max_x && o.min_x <= max_x && min_y <= o.max_y && o.min_y <= max_y;
            }
        };

        struct Point
        {
            double x;
            double y;
        };

        static constexpr size_t kNodeSize = 16;

        /// Leaves in Hilbert order. When every entry is a point only its coordinates are kept,
        /// otherwise its box; the matching right-side position is in `positions`.
        std::vector<RightPos> positions;
        std::vector<Point> leaf_points;
        std::vector<Rect> leaf_rects;
        bool points_only = false;
        std::vector<Rect> nodes;      /// all node levels, leaf parents first
        std::vector<size_t> level_offsets; /// level l occupies nodes[level_offsets[l], level_offsets[l + 1])
    };


    const Block & getRightBlock(size_t idx) const { return right_blocks[idx]; }
    size_t rightBlocksCount() const { return right_blocks.size(); }
    SharedHeader getRightHeader() const { return right_header; }
    const std::vector<RTree> & getSubTrees() const { return sub_trees; }

private:
    std::shared_ptr<TableJoin> table_join;
    SharedHeader right_header;

    String left_geom_col;
    String right_geom_col;
    String filter_col_name;        /// output column name of the mixed join expression
    double bbox_expand = 0.0;      /// for distance predicates (e.g. st_dwithin): expand query bbox by this amount

    /// Optional cheap non-spatial pre-filter (e.g. `b1.id < b2.id` from the ON clause).
    /// Evaluated BEFORE the spatial predicate to prune candidates without geometry work.
    ExpressionActionsPtr pre_filter_expr;
    String              pre_filter_col_name;

    /// Serialises concurrent addBlockToJoin() calls (parallel build via supportParallelJoin).
    /// joinBlock() is read-only after build and needs no lock.
    std::mutex build_mutex;

    /// Protects setTotals/getTotals against concurrent calls from multiple
    /// FillingRightJoinSideTransform instances (one per parallel build thread).
    mutable std::mutex totals_mutex;

    std::vector<Block> right_blocks;

    /// Entries buffered during build phase; consumed by runPostBuildPhase().
    /// Per-block entries as addBlockToJoin() produced them; concatenated into
    /// pending_entries in parallel by runPostBuildPhase(), so ingest never copies
    /// the whole right side under build_mutex while the vector grows.
    std::vector<std::vector<std::pair<BGBox, RightPos>>> pending_chunks;
    std::vector<std::pair<BGBox, RightPos>> pending_entries;

    /// Sub-trees built in parallel by runPostBuildPhase() — one per CPU core.
    /// Each covers a contiguous slice of pending_entries (packing/STR algorithm).
    /// joinBlock() queries all sub-trees and merges candidates; query overhead vs a
    /// single large tree is O(K × log(N/K)) instead of O(log N), acceptable because
    /// empty-result queries dominate and their cost scales with tree depth not output.
    std::vector<RTree> sub_trees;

    /// Coarse occupancy grid over the right side's bounding boxes, built with the trees.
    /// A probe whose (expanded) box touches no occupied cell cannot hit any tree, so
    /// the tree walk is skipped; for a selective join that is nearly every probe row.
    /// Empty `grid_cells` means the grid is disabled and every probe walks the trees.
    static constexpr size_t kGridSide = 1024;
    std::vector<UInt8> grid_cells;
    double grid_min_x = 0, grid_min_y = 0, grid_inv_dx = 0, grid_inv_dy = 0;
    bool gridMayHit(const BGBox & box) const;
    void buildOccupancyGrid();

    size_t total_right_rows = 0;
    size_t total_right_bytes = 0;

    /// Evaluates independent predicate groups of one large probe batch in parallel; created on first use.
    std::unique_ptr<ThreadPool> group_pool;
    std::once_flag group_pool_once;
    /// joinBlock() calls currently running; few of them means the probe is in its tail.
    std::atomic<size_t> active_probes = 0;
    ThreadPool & getGroupPool();
    /// Concatenate pending_chunks into pending_entries (parallel copy).
    void gatherPendingChunks();
    /// Pack one sub-tree per run of chunks, without gathering (large right sides).
    void buildSubTreesFromChunks(size_t total_entries);
    void allocateRightMatched();

    Block left_sample; /// stored by initialize()

    /// RIGHT JOIN support: tracks which right rows have been matched during probe.
    /// Indexed as right_matched_per_block[block_idx][row_idx]. Populated lazily in
    /// runPostBuildPhase() (one inner vector per right block, all 0).
    /// Byte-per-row (char) allows relaxed-atomic writes from concurrent joinBlock() threads:
    /// multiple threads may race to write 1 to the same byte, which is safe because
    /// (a) all writers write the same value and (b) getNonJoinedBlocks() is called only
    /// after all joinBlock() invocations have completed (pipeline synchronisation barrier).
    std::vector<std::vector<char>> right_matched_per_block;
};

}
