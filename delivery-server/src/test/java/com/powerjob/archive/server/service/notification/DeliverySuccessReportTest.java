package com.powerjob.archive.server.service.notification;

import com.powerjob.archive.server.service.notification.DeliverySuccessReportRepository.Counts;
import com.powerjob.archive.server.service.notification.DeliverySuccessReportRepository.Day;
import com.powerjob.archive.server.service.notification.DeliverySuccessReportRepository.Ftp;
import com.powerjob.archive.server.service.notification.DeliverySuccessReportRepository.Snapshot;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DeliverySuccessReportTest {
    @Test void multiDayReportKeepsTotalsWithinTheRobotUtf8Limit() {
        // 多日消息达到机器人字节上限时保留区间总量，并以完整业务日为单位说明省略量。
        LocalDate start = LocalDate.of(2031, 5, 1);
        var days = new ArrayList<Day>();
        var ftp = new ArrayList<Ftp>();
        for (int offset = 0; offset < 90; offset++) {
            var date = start.plusDays(offset);
            days.add(new Day(date, 1, 30_000_000));
            ftp.add(new Ftp(date, "alibaba", "交付实体", 1, 30_000_000));
        }
        LocalDate end = start.plusDays(89);
        var snapshot = new Snapshot(List.of(), true, "fixture", OffsetDateTime.of(end.atTime(12, 0), ZoneOffset.UTC),
                new Counts(90, 90, 90, 90, 2_700_000_000L, 90, 3_600_000_000L), days, ftp);
        var markdown = DeliverySuccessReport.markdown(start, end, snapshot);
        long visibleDays = markdown.lines().filter(line -> line.startsWith("### ")).count();
        assertTrue(markdown.getBytes(StandardCharsets.UTF_8).length <= 4096);
        assertTrue(markdown.contains("合计 **2.70 GB** · 90 包"));
        assertTrue(markdown.contains("2031 年 5 月 1 日 至 7 月 29 日"));
        assertTrue(visibleDays > 0 && visibleDays < days.size());
        assertEquals(visibleDays, markdown.lines().filter(line -> line.startsWith("> 交付实体　")).count());
        assertTrue(markdown.contains("另有 " + (days.size() - visibleDays) + " 个交付日未展开"));
    }

    @Test void oneDayShowsEntitiesWithoutRepeatingTheDate() {
        // 单日汇报只显示一次业务日。实体过多仍保留已显示的完整行，并给出该日省略量。
        LocalDate day = LocalDate.of(2031, 5, 1);
        var ftp = new ArrayList<Ftp>();
        for (int index = 1; index <= 90; index++) {
            ftp.add(new Ftp(day, "alibaba", "交付实体".repeat(12) + index, 1, 1_000_000_000L));
        }
        var snapshot = new Snapshot(List.of(), true, "fixture", OffsetDateTime.of(day.atTime(12, 0), ZoneOffset.UTC),
                new Counts(1, 1, 1, 90, 90_000_000_000L, 90, 90_000_000_000L),
                List.of(new Day(day, 90, 90_000_000_000L)), ftp);
        String markdown = DeliverySuccessReport.markdown(day, day, snapshot);
        long visibleEntities = markdown.lines().filter(line -> line.startsWith("> 交付实体")).count();
        assertTrue(markdown.getBytes(StandardCharsets.UTF_8).length <= 4096);
        assertTrue(markdown.contains("合计 **90.00 GB** · 90 包"));
        assertTrue(visibleEntities > 0 && visibleEntities < ftp.size());
        assertTrue(markdown.contains("> 另有 " + (ftp.size() - visibleEntities) + " 个实体未展开"));
        assertFalse(markdown.contains("### "));
        assertFalse(markdown.contains("个交付日未展开"));
    }

    @Test void crossYearReportKeepsFullDatesAndDisambiguatesVendors() {
        // 跨年日期写明年份。厂商重名实体和带 Markdown 特殊字符的编码在群内保持可辨识。
        LocalDate start = LocalDate.of(2031, 12, 31);
        LocalDate end = start.plusDays(1);
        var snapshot = new Snapshot(List.of(), true, "fixture", OffsetDateTime.of(end.atTime(12, 0), ZoneOffset.UTC),
                new Counts(2, 3, 2, 3, 4_000_000_000L, 3, 4_000_000_000L),
                List.of(new Day(start, 1, 1_000_000_000L), new Day(end, 2, 3_000_000_000L)),
                List.of(new Ftp(start, "厂商甲", "jun", 1, 1_000_000_000L),
                        new Ftp(end, "厂商乙", "jun", 1, 2_000_000_000L),
                        new Ftp(end, "厂商乙", "#备用", 1, 1_000_000_000L)));
        String markdown = DeliverySuccessReport.markdown(start, end, snapshot);
        assertTrue(markdown.contains("### 2031 年 12 月 31 日"));
        assertTrue(markdown.contains("### 2032 年 1 月 1 日"));
        assertTrue(markdown.contains("> 厂商甲/jun　**1.00 GB** · 1 包"));
        assertTrue(markdown.contains("> 厂商乙/jun　**2.00 GB** · 1 包  \n> `#备用`　**1.00 GB** · 1 包"));
    }
}
