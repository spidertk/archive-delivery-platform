package com.powerjob.archive.server.service.notification;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;

@Repository
public class DeliverySuccessReportRepository {
    private static final String REPORT_SQL = loadQuery();
    private final NamedParameterJdbcTemplate jdbc;
    private final ObjectMapper mapper;

    public DeliverySuccessReportRepository(NamedParameterJdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    @Transactional(readOnly = true)
    public Snapshot snapshot(LocalDate startDate, LocalDate endDate) {
        // 单条 SQL 在同一快照内核对节点和来源血缘，只投影接口总量和群消息使用的日、实体汇总。
        String result = jdbc.queryForObject(REPORT_SQL, Map.of("startDate", startDate, "endDate", endDate), String.class);
        try {
            return mapper.readValue(result, Snapshot.class);
        } catch (JsonProcessingException failed) {
            throw new IllegalStateException("Cannot read the aggregated delivery summary");
        }
    }

    private static String loadQuery() {
        try (var query = new ClassPathResource("sql/delivery-success-report.sql").getInputStream()) {
            return new String(query.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException failed) {
            throw new UncheckedIOException("Cannot load delivery report query", failed);
        }
    }

    record Snapshot(List<Long> incompleteBatchIds, boolean verified, String fingerprint, OffsetDateTime completedAt,
                    Counts counts, List<Day> days, List<Ftp> ftp) {}
    record Counts(long batches, long submissions, long days, long packages, long artifactBytes, long sources, long sourceBytes) {}
    record Day(LocalDate date, long packages, long bytes) {}
    record Ftp(LocalDate date, String vendorCode, String entityCode, long packages, long bytes) {}
}
