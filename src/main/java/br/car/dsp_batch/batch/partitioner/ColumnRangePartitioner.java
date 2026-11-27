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
 * Partitions a table by contiguous primary-key ranges for parallel workers.
 * <p>
 * Integer-like PKs use {@code MIN}/{@code MAX} on the column as declared. Text-like PKs use
 * ordered {@code OFFSET} cuts. {@link RangeBoundaryStyle} controls whether {@code maxId} in the
 * execution context is inclusive (admin jobs) or an exclusive upper bound (AOI and layers).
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
            log.debug("PK {} classified as integer-like; using MIN/MAX without CAST", column);
            return partitionIntegerLike(size);
        }
        log.debug("PK {} classified as text-like; using ordered OFFSET/LIMIT cuts", column);
        return partitionTextLike(size);
    }

    private Map<String, ExecutionContext> partitionIntegerLike(int gridSize) {
        String minMaxSql = String.format("SELECT MIN(%s), MAX(%s) FROM %s", column, column, table);
        if (hasWhereClause()) {
            minMaxSql += " WHERE " + whereClause;
        }

        log.debug("Executing partitioner query: {}", minMaxSql);

        return jdbcTemplate.query(minMaxSql, rs -> {
            if (!rs.next()) {
                log.warn("Partitioner found no records in table {}. No partitions created.", table);
                return new HashMap<>();
            }

            long min = rs.getLong(1);
            boolean minNull = rs.wasNull();
            long max = rs.getLong(2);
            boolean maxNull = rs.wasNull();

            if (minNull && maxNull) {
                return singlePartitionWithoutRange();
            }
            if (minNull || maxNull || min == max) {
                log.warn("MIN/MAX returned null or a single value for table {}. Creating one partition.", table);
                return singleRangePartition(min, max);
            }

            log.info("Partitioning column '{}' (udt={}) from {} to {} into {} partitions.",
                    column, primaryKeyUdtName, min, max, gridSize);

            if (boundaryStyle == RangeBoundaryStyle.INCLUSIVE_MAX) {
                return buildInclusiveNumericPartitions(min, max, gridSize);
            }
            return buildExclusiveNumericPartitions(min, max, gridSize);
        });
    }

    private Map<String, ExecutionContext> buildInclusiveNumericPartitions(long min, long max, int gridSize) {
        long totalRecords = max - min + 1;
        long baseSize = totalRecords / gridSize;
        long remaining = totalRecords % gridSize;

        Map<String, ExecutionContext> result = new HashMap<>();
        long currentId = min;

        for (int i = 0; i < gridSize; i++) {
            long partitionSize = baseSize + (i < remaining ? 1 : 0);
            if (partitionSize <= 0) {
                continue;
            }
            long startId = currentId;
            long endId = startId + partitionSize - 1;

            ExecutionContext value = new ExecutionContext();
            value.putLong(MIN_ID, startId);
            value.putLong(MAX_ID, endId);
            result.put("partition" + i, value);
            log.info("Created partition {}: minId={}, maxId={}", i, startId, endId);

            currentId = endId + 1;
        }
        return result;
    }

    private Map<String, ExecutionContext> buildExclusiveNumericPartitions(long min, long max, int gridSize) {
        long totalSpan = max - min + 1;
        long baseSize = totalSpan / gridSize;
        long remaining = totalSpan % gridSize;

        Map<String, ExecutionContext> result = new HashMap<>();
        long rangeStart = min;

        for (int i = 0; i < gridSize; i++) {
            long partitionSize = baseSize + (i < remaining ? 1 : 0);
            if (partitionSize <= 0) {
                continue;
            }
            long rangeEndExclusive = rangeStart + partitionSize;

            ExecutionContext value = new ExecutionContext();
            value.putString(MIN_ID, Long.toString(rangeStart));
            value.putString(MAX_ID, Long.toString(rangeEndExclusive));
            result.put("partition" + i, value);
            log.info("Created partition {}: minId={}, maxId={} (exclusive)",
                    i, rangeStart, rangeEndExclusive);

            rangeStart = rangeEndExclusive;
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

        List<String> cuts = new ArrayList<>();
        for (int i = 1; i < gridSize; i++) {
            cuts.add(pkAtOffset(count * i / gridSize));
        }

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

    private long countRows() {
        String sql = "SELECT COUNT(*) FROM " + table;
        if (hasWhereClause()) {
            sql += " WHERE " + whereClause;
        }
        Long count = jdbcTemplate.queryForObject(sql, Long.class);
        log.debug("Text PK partition row count: table={}, column={}, count={}", table, column, count);
        return count == null ? 0L : count;
    }

    private String pkAtOffset(long offset) {
        StringBuilder sql = new StringBuilder("SELECT ").append(column).append(" FROM ").append(table);
        if (hasWhereClause()) {
            sql.append(" WHERE ").append(whereClause);
        }
        sql.append(" ORDER BY ").append(column).append(" LIMIT 1 OFFSET ?");
        log.debug("Text PK partition cut query: table={}, column={}, offset={}, sql={}",
                table, column, offset, sql);
        List<String> found = jdbcTemplate.query(sql.toString(), (rs, rowNum) -> rs.getString(1), offset);
        if (found.isEmpty() || found.getFirst() == null || found.getFirst().isBlank()) {
            throw new IllegalStateException(
                    "Missing PK at offset " + offset + " on " + table + " column " + column);
        }
        return found.getFirst();
    }

    private Map<String, ExecutionContext> singleRangePartition(long min, long max) {
        Map<String, ExecutionContext> result = new HashMap<>();
        ExecutionContext value = new ExecutionContext();
        if (boundaryStyle == RangeBoundaryStyle.INCLUSIVE_MAX) {
            value.putLong(MIN_ID, min);
            value.putLong(MAX_ID, max);
        } else {
            value.putString(MIN_ID, Long.toString(min));
            value.putString(MAX_ID, Long.toString(max + 1));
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