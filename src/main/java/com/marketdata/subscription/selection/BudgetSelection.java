package com.marketdata.subscription.selection;

import java.util.List;
import java.util.Map;

public record BudgetSelection(
        List<RankedCandidate> selected,
        Map<String, String> rejected
) {}
