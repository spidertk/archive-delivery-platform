package com.powerjob.archive.server.service.notification;

import com.powerjob.archive.server.service.notification.DeliverySuccessReportRepository.Day;
import com.powerjob.archive.server.service.notification.DeliverySuccessReportRepository.Ftp;
import com.powerjob.archive.server.service.notification.DeliverySuccessReportRepository.Snapshot;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

final class DeliverySuccessReport {
    private static final int MAX_BYTES = 4096;
    private static final ZoneId BEIJING = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter MONTH_DAY = DateTimeFormatter.ofPattern("M 月 d 日", Locale.ROOT);
    private static final DateTimeFormatter FULL_DAY = DateTimeFormatter.ofPattern("uuuu 年 M 月 d 日", Locale.ROOT);
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm", Locale.ROOT);
    private static final Pattern INLINE_CONTROL = Pattern.compile("[\\p{Cntrl}\\p{Cf}\\p{Zl}\\p{Zp}]");
    private static final Pattern PLAIN_ENTITY = Pattern.compile("[\\p{L}\\p{N}][\\p{L}\\p{N}\\p{M}./-]*");

    private DeliverySuccessReport() {}

    static String markdown(LocalDate startDate, LocalDate endDate, Snapshot report) {
        // 总量来自数据库快照。每个业务日紧接实际交付实体，超长消息保留总量和完整的明细行。
        boolean singleDay = startDate.equals(endDate);
        var dayFormat = startDate.getYear() == endDate.getYear() ? MONTH_DAY : FULL_DAY;
        String period = FULL_DAY.format(startDate) + (singleDay ? "" : " 至 " + dayFormat.format(endDate));
        var counts = report.counts();
        String header = "## 交付完成\n\n**" + period + "**（北京时间）\n\n合计 "
                + metrics(counts.packages(), counts.artifactBytes());
        String footer = "\n\n最晚完成 " + TIME.format(report.completedAt().atZoneSameInstant(BEIJING));
        var entitiesByDay = report.ftp().stream().collect(Collectors.groupingBy(Ftp::date));
        var ambiguousCodes = sharedEntityCodes(report.ftp());
        StringBuilder message = new StringBuilder(header);
        int remaining = MAX_BYTES - utf8Size(header) - utf8Size(footer);
        int hiddenDays = report.days().size();
        for (Day day : report.days()) {
            String heading = singleDay ? "\n\n" : "\n\n### " + dayFormat.format(day.date()) + "\n\n"
                    + metrics(day.packages(), day.bytes()) + "\n\n";
            int noteBytes = hiddenDays > 1 ? utf8Size(omittedDays(hiddenDays - 1)) : 0;
            String section = daySection(heading, entitiesByDay.getOrDefault(day.date(), List.of()),
                    ambiguousCodes, remaining - noteBytes);
            if (section.isEmpty()) break;
            message.append(section);
            remaining -= utf8Size(section);
            hiddenDays--;
        }
        if (hiddenDays > 0) message.append(omittedDays(hiddenDays));
        return message.append(footer).toString();
    }

    private static String daySection(String heading, List<Ftp> entities, Set<String> sharedEntityCodes, int budget) {
        // 每个展开的业务日至少带一个实体。只追加完整行，并为同日未展开的实体留出说明空间。
        StringBuilder section = new StringBuilder(heading);
        int remaining = budget - utf8Size(heading);
        int hidden = entities.size();
        for (Ftp row : entities) {
            String label = entityLabel(row, sharedEntityCodes.contains(row.entityCode()));
            String line = "> " + label + "　" + metrics(row.packages(), row.bytes()) + "  \n";
            int size = utf8Size(line);
            int noteBytes = hidden > 1 ? utf8Size(omittedEntities(hidden - 1)) : 0;
            if (size + noteBytes > remaining) break;
            section.append(line);
            remaining -= size;
            hidden--;
        }
        if (hidden == entities.size()) return "";
        if (hidden > 0) section.append(omittedEntities(hidden));
        return section.toString().stripTrailing();
    }

    private static Set<String> sharedEntityCodes(List<Ftp> entities) {
        // 同一编码在不同业务日也要保持身份可辨，按整个区间判断是否需要补厂商。
        var vendorsByEntity = entities.stream().collect(Collectors.groupingBy(Ftp::entityCode,
                Collectors.mapping(Ftp::vendorCode, Collectors.toSet())));
        return vendorsByEntity.entrySet().stream()
                .filter(entry -> entry.getValue().size() > 1)
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
    }

    private static String entityLabel(Ftp row, boolean includeVendor) {
        // 默认用简短的实体编码，必要时加厂商消除同名。含 Markdown 字符的编码按正文显示。
        String name = includeVendor ? row.vendorCode() + "/" + row.entityCode() : row.entityCode();
        String text = INLINE_CONTROL.matcher(name).replaceAll(" ").strip();
        return PLAIN_ENTITY.matcher(text).matches() ? text : "`" + text.replace('`', '｀') + "`";
    }

    private static String metrics(long packages, long bytes) {
        return "**" + String.format(Locale.ROOT, "%,.2f GB", BigDecimal.valueOf(bytes, 9))
                + "** · " + count(packages) + " 包";
    }

    private static String omittedDays(int days) {
        return "\n\n另有 " + count(days) + " 个交付日未展开";
    }

    private static String omittedEntities(int entities) {
        return "> 另有 " + count(entities) + " 个实体未展开";
    }

    private static String count(long value) { return String.format(Locale.ROOT, "%,d", value); }
    private static int utf8Size(String content) { return content.getBytes(StandardCharsets.UTF_8).length; }
}
