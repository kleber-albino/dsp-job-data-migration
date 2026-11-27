package br.car.dsp_batch.batch.partitioner;

import org.junit.jupiter.api.Test;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.jdbc.core.RowMapper;

import java.sql.ResultSet;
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
    void partition_IntegerExclusive_UsesSemiOpenBounds() throws Exception {
        JdbcOperations jdbc = mock(JdbcOperations.class);
        when(jdbc.query(contains("MIN"), any(ResultSetExtractor.class))).thenAnswer(invocation -> {
            ResultSetExtractor<?> extractor = invocation.getArgument(1);
            ResultSet rs = mock(ResultSet.class);
            when(rs.next()).thenReturn(true);
            when(rs.getLong(1)).thenReturn(1L);
            when(rs.getLong(2)).thenReturn(100L);
            when(rs.wasNull()).thenReturn(false, false);
            return extractor.extractData(rs);
        });

        ColumnRangePartitioner partitioner = new ColumnRangePartitioner(
                jdbc, "src.t", "id", null, "int4", ColumnRangePartitioner.RangeBoundaryStyle.EXCLUSIVE_MAX);

        Map<String, ExecutionContext> partitions = partitioner.partition(4);

        assertEquals("1", partitions.get("partition0").getString(ColumnRangePartitioner.MIN_ID));
        assertEquals("26", partitions.get("partition0").getString(ColumnRangePartitioner.MAX_ID));
        assertEquals("76", partitions.get("partition3").getString(ColumnRangePartitioner.MIN_ID));
        assertEquals("101", partitions.get("partition3").getString(ColumnRangePartitioner.MAX_ID));
        verify(jdbc, never()).query(contains("ORDER BY"), any(RowMapper.class), any());
    }

    @Test
    void partition_IntegerInclusive_KeepsLongBounds() throws Exception {
        JdbcOperations jdbc = mock(JdbcOperations.class);
        when(jdbc.query(contains("MIN"), any(ResultSetExtractor.class))).thenAnswer(invocation -> {
            ResultSetExtractor<?> extractor = invocation.getArgument(1);
            ResultSet rs = mock(ResultSet.class);
            when(rs.next()).thenReturn(true);
            when(rs.getLong(1)).thenReturn(1L);
            when(rs.getLong(2)).thenReturn(4L);
            when(rs.wasNull()).thenReturn(false, false);
            return extractor.extractData(rs);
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
        when(jdbc.query(contains("ORDER BY pk"), any(RowMapper.class), any())).thenAnswer(invocation -> {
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