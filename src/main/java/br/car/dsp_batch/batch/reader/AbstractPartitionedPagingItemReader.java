package br.car.dsp_batch.batch.reader;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.database.JdbcPagingItemReader;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.Map;

/**
 * Base paginated reader. Subclasses bind partition bounds on the PK column.
 */
@Slf4j
public abstract class AbstractPartitionedPagingItemReader<T> extends JdbcPagingItemReader<T> {

    protected AbstractPartitionedPagingItemReader(DataSource dataSource, int pageSize) {
        super();
        this.setDataSource(dataSource);
        this.setPageSize(pageSize);
    }

    /**
     * Administrative unit jobs: {@code CAST(pk AS BIGINT) >= :minId AND <= :maxId}.
     */
    protected AbstractPartitionedPagingItemReader(DataSource dataSource,
                                                  Long minId,
                                                  Long maxId,
                                                  int pageSize) {
        this(dataSource, pageSize);
        if (minId != null && maxId != null) {
            log.info("Configuring reader with inclusive ID range: {}-{}", minId, maxId);
            Map<String, Object> parameterValues = new HashMap<>();
            parameterValues.put("minId", minId);
            parameterValues.put("maxId", maxId);
            this.setParameterValues(parameterValues);
        } else {
            log.info("Configuring reader without an ID range (full partition scan).");
        }
    }

    /**
     * AOI and layer jobs: {@code pk >= :minId AND pk < :maxId} when each bound is present.
     */
    protected AbstractPartitionedPagingItemReader(DataSource dataSource,
                                                  String minId,
                                                  String maxId,
                                                  int pageSize,
                                                  boolean exclusiveUpperBound) {
        this(dataSource, pageSize);
        if (!exclusiveUpperBound) {
            throw new IllegalArgumentException("Use the Long constructor for inclusive ranges");
        }
        Map<String, Object> parameterValues = new HashMap<>();
        boolean hasMin = minId != null && !minId.isBlank();
        boolean hasMax = maxId != null && !maxId.isBlank();
        if (hasMin) {
            parameterValues.put("minId", minId);
        }
        if (hasMax) {
            parameterValues.put("maxId", maxId);
        }
        if (!parameterValues.isEmpty()) {
            log.info("Configuring reader with semi-open PK range: minId={}, maxId={}", minId, maxId);
            this.setParameterValues(parameterValues);
        } else {
            log.info("Configuring reader without an ID range (full partition scan).");
        }
    }

    protected static void appendSemiOpenPkFilter(StringBuilder where,
                                               String partitionColumn,
                                               boolean hasMin,
                                               boolean hasMax) {
        if (hasMin) {
            where.append(" AND ").append(partitionColumn).append(" >= :minId");
        }
        if (hasMax) {
            where.append(" AND ").append(partitionColumn).append(" < :maxId");
        }
    }
}