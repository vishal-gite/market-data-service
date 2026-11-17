package com.marketdata.subscription.selection;

import java.util.Comparator;

import org.springframework.stereotype.Component;

@Component
public class SubscriptionPriorityManager {

    public Comparator<RankedCandidate> ordering() {
        return Comparator
                .comparing((RankedCandidate candidate) -> candidate.target().tier())
                .thenComparing(RankedCandidate::requiredCoverage, Comparator.reverseOrder())
                .thenComparing(Comparator.comparingDouble(RankedCandidate::score).reversed())
                .thenComparing(candidate -> -candidate.target().priority().getWeight())
                .thenComparing(candidate -> candidate.target().contractIdentity());
    }
}
