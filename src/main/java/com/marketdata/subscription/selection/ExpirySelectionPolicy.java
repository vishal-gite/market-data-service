package com.marketdata.subscription.selection;

import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.YearMonth;
import java.util.*;

@Component
public class ExpirySelectionPolicy {

    private final SelectionProperties properties;

    public ExpirySelectionPolicy(SelectionProperties properties) {
        this.properties = properties;
    }

    public List<LocalDate> select(Collection<LocalDate> availableExpiries, LocalDate asOfDate, boolean futures) {
        List<LocalDate> valid = availableExpiries.stream()
                .filter(Objects::nonNull)
                .filter(date -> !date.isBefore(asOfDate))
                .distinct()
                .sorted()
                .toList();
        if (valid.isEmpty()) return List.of();

        LinkedHashSet<LocalDate> selected = new LinkedHashSet<>();
        if (properties.getExpiry().isIncludeNearest()) selected.add(valid.getFirst());
        if (properties.getExpiry().isIncludeNext() && valid.size() > 1) selected.add(valid.get(1));
        if (properties.getExpiry().isIncludeMonthly()) {
            YearMonth month = YearMonth.from(valid.getFirst());
            valid.stream()
                    .filter(date -> YearMonth.from(date).equals(month))
                    .max(Comparator.naturalOrder())
                    .ifPresent(selected::add);
        }
        int max = futures
                ? properties.getExpiry().getMaxFutureExpiries()
                : properties.getExpiry().getMaxOptionExpiries();
        return selected.stream().sorted().limit(max).toList();
    }
}
