package br.car.dsp_batch.batch.partitioner;

import org.junit.jupiter.api.Test;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ColumnRangePartitionerTest {

    @Test
    void partition_IntegerExclusive_UsesSemiOpenBounds() {
        JdbcOperations jdbc = mock(JdbcOperations.class);
        when(jdbc.queryForObject(contains("COUNT"), eq(Long.class))).thenReturn(100L);
        when(jdbc.query(contains("ORDER BY id LIMIT 1 OFFSET"), any(RowMapper.class), any())).thenAnswer(invocation -> {
            long offset = ((Number) invocation.getArgument(2)).longValue();
            return List.of(1L + offset);
        });

        ColumnRangePartitioner partitioner = new ColumnRangePartitioner(
                jdbc, "src.t", "id", null, "int4", ColumnRangePartitioner.RangeBoundaryStyle.EXCLUSIVE_MAX);

        Map<String, ExecutionContext> partitions = partitioner.partition(4);

        assertFalse(partitions.get("partition0").containsKey(ColumnRangePartitioner.MIN_ID));
        assertEquals(26L, partitions.get("partition0").getLong(ColumnRangePartitioner.MAX_ID));
        assertEquals(26L, partitions.get("partition1").getLong(ColumnRangePartitioner.MIN_ID));
        assertEquals(51L, partitions.get("partition1").getLong(ColumnRangePartitioner.MAX_ID));
        assertEquals(76L, partitions.get("partition3").getLong(ColumnRangePartitioner.MIN_ID));
        assertFalse(partitions.get("partition3").containsKey(ColumnRangePartitioner.MAX_ID));
        verify(jdbc, never()).query(contains("MIN("), any(RowMapper.class), any());
    }

    @Test
    void partition_IntegerInclusive_KeepsLongBounds() {
        JdbcOperations jdbc = mock(JdbcOperations.class);
        when(jdbc.queryForObject(contains("COUNT"), eq(Long.class))).thenReturn(4L);
        when(jdbc.query(contains("ORDER BY id LIMIT 1 OFFSET"), any(RowMapper.class), any())).thenAnswer(invocation -> {
            long offset = ((Number) invocation.getArgument(2)).longValue();
            return List.of(offset + 1L);
        });

        ColumnRangePartitioner partitioner = new ColumnRangePartitioner(
                jdbc, "src.t", "id", null, "int8", ColumnRangePartitioner.RangeBoundaryStyle.INCLUSIVE_MAX);

        Map<String, ExecutionContext> partitions = partitioner.partition(2);

        assertEquals(1L, partitions.get("partition0").getLong(ColumnRangePartitioner.MIN_ID));
        assertEquals(2L, partitions.get("partition0").getLong(ColumnRangePartitioner.MAX_ID));
        assertEquals(3L, partitions.get("partition1").getLong(ColumnRangePartitioner.MIN_ID));
        assertEquals(4L, partitions.get("partition1").getLong(ColumnRangePartitioner.MAX_ID));
    }

    @Test
    void partition_TextPk_UsesOrderedOffsetsWithoutCollate() {
        JdbcOperations jdbc = mock(JdbcOperations.class);
        when(jdbc.queryForObject(contains("COUNT"), eq(Long.class))).thenReturn(4L);
        when(jdbc.query(contains("ORDER BY pk LIMIT 1 OFFSET"), any(RowMapper.class), any())).thenAnswer(invocation -> {
            long offset = ((Number) invocation.getArgument(2)).longValue();
            return List.of("cut-" + offset);
        });

        ColumnRangePartitioner partitioner = new ColumnRangePartitioner(
                jdbc, "src.t", "pk", null, "text", ColumnRangePartitioner.RangeBoundaryStyle.EXCLUSIVE_MAX);

        Map<String, ExecutionContext> partitions = partitioner.partition(4);

        assertEquals("cut-1", partitions.get("partition0").getString(ColumnRangePartitioner.MAX_ID));
        assertFalse(partitions.get("partition0").containsKey(ColumnRangePartitioner.MIN_ID));
        assertEquals("cut-1", partitions.get("partition1").getString(ColumnRangePartitioner.MIN_ID));
        assertEquals("cut-2", partitions.get("partition1").getString(ColumnRangePartitioner.MAX_ID));
        assertEquals("cut-3", partitions.get("partition3").getString(ColumnRangePartitioner.MIN_ID));
        assertFalse(partitions.get("partition3").containsKey(ColumnRangePartitioner.MAX_ID));
        verify(jdbc).query(contains("ORDER BY pk LIMIT 1 OFFSET"), any(RowMapper.class), eq(1L));
    }

    @Test
    void partition_TextSingleWorker_SkipsBoundaryQueries() {
        JdbcOperations jdbc = mock(JdbcOperations.class);
        ColumnRangePartitioner partitioner = new ColumnRangePartitioner(
                jdbc, "src.t", "pk", null, "varchar", ColumnRangePartitioner.RangeBoundaryStyle.EXCLUSIVE_MAX);

        Map<String, ExecutionContext> partitions = partitioner.partition(1);

        assertEquals(1, partitions.size());
        assertFalse(partitions.get("partition0").containsKey(ColumnRangePartitioner.MIN_ID));
        verify(jdbc, never()).queryForObject(anyString(), eq(Long.class));
    }
}