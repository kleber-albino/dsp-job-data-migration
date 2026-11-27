package br.car.dsp_batch.batch.partitioner;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Partitions a table by primary-key ranges for parallel workers.
 * <p>
 * Row-count-balanced cuts use {@code ORDER BY} + {@code OFFSET} on the PK column (integer and text).
 * {@link RangeBoundaryStyle} controls whether {@code maxId} in the execution context is inclusive
 * (admin jobs) or an exclusive upper bound (AOI and layers).
 */
@Slf4j
public class ColumnRangePartitioner implements Partitioner {

    public static final String MIN_ID = "minId";
    public static final String MAX_ID = "maxId";

    public enum RangeBoundaryStyle {
        /** {@code pk >= minId AND pk <= maxId} — administrative unit jobs. */
        INCLUSIVE_MAX,
        /** {@code pk >= minId AND pk < maxId} when both ends are present. */
        EXCLUSIVE_MAX
    }

    private final JdbcOperations jdbcTemplate;
    private final String table;
    private final String column;
    private final String whereClause;
    private final String primaryKeyUdtName;
    private final RangeBoundaryStyle boundaryStyle;

    public ColumnRangePartitioner(DataSource dataSource,
                                  String table,
                                  String column,
                                  String whereClause,
                                  String primaryKeyUdtName,
                                  RangeBoundaryStyle boundaryStyle) {
        this(new JdbcTemplate(dataSource), table, column, whereClause, primaryKeyUdtName, boundaryStyle);
    }

    ColumnRangePartitioner(JdbcOperations jdbcTemplate,
                           String table,
                           String column,
                           String whereClause,
                           String primaryKeyUdtName,
                           RangeBoundaryStyle boundaryStyle) {
        this.jdbcTemplate = jdbcTemplate;
        this.table = table;
        this.column = column;
        this.whereClause = whereClause;
        this.primaryKeyUdtName = primaryKeyUdtName;
        this.boundaryStyle = boundaryStyle;
    }

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {
        int size = Math.max(1, gridSize);
        log.debug("Starting PK partitioning: table={}, column={}, udt={}, style={}, gridSize={}, where={}",
                table, column, primaryKeyUdtName, boundaryStyle, size, whereClause);
        if (SourcePrimaryKeyCatalog.isIntegerLikePkUdt(primaryKeyUdtName)) {
            log.debug("PK {} classified as integer-like; using ordered OFFSET/LIMIT cuts", column);
            return partitionIntegerLike(size);
        }
        log.debug("PK {} classified as text-like; using ordered OFFSET/LIMIT cuts", column);
        return partitionTextLike(size);
    }

    private Map<String, ExecutionContext> partitionIntegerLike(int gridSize) {
        if (gridSize == 1) {
            return singlePartitionWithoutRange();
        }

        long count = countRows();
        if (count == 0) {
            return singlePartitionWithoutRange();
        }
        if (count == 1) {
            long only = pkAtOffsetLong(0);
            return singleRangePartition(only, only);
        }

        log.info("Partitioning column '{}' (udt={}) with {} rows into {} partitions.",
                column, primaryKeyUdtName, count, gridSize);

        if (boundaryStyle == RangeBoundaryStyle.EXCLUSIVE_MAX) {
            return buildExclusiveVolumePartitionsLong(count, gridSize);
        }
        return buildInclusiveVolumePartitionsLong(count, gridSize);
    }

    private Map<String, ExecutionContext> buildInclusiveVolumePartitionsLong(long count, int gridSize) {
        Map<String, ExecutionContext> result = new HashMap<>();

        for (int i = 0; i < gridSize; i++) {
            long startOffset = i * count / gridSize;
            long endOffset = (i + 1L) * count / gridSize - 1;
            if (startOffset > endOffset) {
                continue;
            }

            long min = pkAtOffsetLong(startOffset);
            long max = pkAtOffsetLong(endOffset);
            ExecutionContext value = new ExecutionContext();
            value.putLong(MIN_ID, min);
            value.putLong(MAX_ID, max);
            result.put("partition" + i, value);
            log.info("Created partition {}: minId={}, maxId={}", i, min, max);
        }
        return result;
    }

    private Map<String, ExecutionContext> buildExclusiveVolumePartitionsLong(long count, int gridSize) {
        List<Long> cuts = volumeCutPrimaryKeysLong(count, gridSize);
        Map<String, ExecutionContext> result = new HashMap<>();

        for (int i = 0; i < gridSize; i++) {
            ExecutionContext ctx = new ExecutionContext();
            if (i > 0) {
                ctx.putLong(MIN_ID, cuts.get(i - 1));
            }
            if (i < gridSize - 1) {
                ctx.putLong(MAX_ID, cuts.get(i));
            }
            result.put("partition" + i, ctx);
            log.info("Created integer partition {}: minId={}, maxId={} (exclusive)",
                    i, ctx.get(MIN_ID), ctx.get(MAX_ID));
        }
        return result;
    }

    private Map<String, ExecutionContext> partitionTextLike(int gridSize) {
        if (gridSize == 1) {
            return singlePartitionWithoutRange();
        }

        long count = countRows();
        if (count == 0) {
            return singlePartitionWithoutRange();
        }

        List<String> cuts = volumeCutPrimaryKeysText(count, gridSize);

        Map<String, ExecutionContext> result = new HashMap<>();
        for (int i = 0; i < gridSize; i++) {
            ExecutionContext ctx = new ExecutionContext();
            if (i > 0) {
                ctx.putString(MIN_ID, cuts.get(i - 1));
            }
            if (i < gridSize - 1) {
                ctx.putString(MAX_ID, cuts.get(i));
            }
            result.put("partition" + i, ctx);
            log.info("Created text partition {}: minId={}, maxId={} (exclusive)",
                    i, ctx.get(MIN_ID), ctx.get(MAX_ID));
        }
        return result;
    }

    private List<Long> volumeCutPrimaryKeysLong(long count, int gridSize) {
        List<Long> cuts = new ArrayList<>();
        for (int i = 1; i < gridSize; i++) {
            cuts.add(pkAtOffsetLong(count * i / gridSize));
        }
        return cuts;
    }

    private List<String> volumeCutPrimaryKeysText(long count, int gridSize) {
        List<String> cuts = new ArrayList<>();
        for (int i = 1; i < gridSize; i++) {
            cuts.add(pkAtOffsetText(count * i / gridSize));
        }
        return cuts;
    }

    private long countRows() {
        String sql = "SELECT COUNT(*) FROM " + table;
        if (hasWhereClause()) {
            sql += " WHERE " + whereClause;
        }
        Long count = jdbcTemplate.queryForObject(sql, Long.class);
        log.debug("Partition row count: table={}, column={}, count={}", table, column, count);
        return count == null ? 0L : count;
    }

    private long pkAtOffsetLong(long offset) {
        List<Long> found = jdbcTemplate.query(partitionCutSql(), (rs, rowNum) -> rs.getLong(1), offset);
        if (found.isEmpty()) {
            throw missingPkAtOffset(offset);
        }
        Long value = found.getFirst();
        if (value == null) {
            throw missingPkAtOffset(offset);
        }
        return value;
    }

    private String pkAtOffsetText(long offset) {
        List<String> found = jdbcTemplate.query(partitionCutSql(), (rs, rowNum) -> rs.getString(1), offset);
        if (found.isEmpty() || found.getFirst() == null || found.getFirst().isBlank()) {
            throw missingPkAtOffset(offset);
        }
        return found.getFirst();
    }

    private String partitionCutSql() {
        StringBuilder sql = new StringBuilder("SELECT ").append(column).append(" FROM ").append(table);
        if (hasWhereClause()) {
            sql.append(" WHERE ").append(whereClause);
        }
        sql.append(" ORDER BY ").append(column).append(" LIMIT 1 OFFSET ?");
        return sql.toString();
    }

    private IllegalStateException missingPkAtOffset(long offset) {
        return new IllegalStateException(
                "Missing PK at offset " + offset + " on " + table + " column " + column);
    }

    private Map<String, ExecutionContext> singleRangePartition(long min, long max) {
        Map<String, ExecutionContext> result = new HashMap<>();
        ExecutionContext value = new ExecutionContext();
        if (boundaryStyle == RangeBoundaryStyle.INCLUSIVE_MAX) {
            value.putLong(MIN_ID, min);
            value.putLong(MAX_ID, max);
        } else {
            value.putLong(MIN_ID, min);
            value.putLong(MAX_ID, max + 1);
        }
        result.put("partition0", value);
        return result;
    }

    private Map<String, ExecutionContext> singlePartitionWithoutRange() {
        Map<String, ExecutionContext> result = new HashMap<>();
        result.put("partition0", new ExecutionContext());
        return result;
    }

    private boolean hasWhereClause() {
        return whereClause != null && !whereClause.trim().isEmpty();
    }
}