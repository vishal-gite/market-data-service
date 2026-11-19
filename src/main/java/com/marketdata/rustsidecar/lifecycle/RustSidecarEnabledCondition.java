package com.marketdata.rustsidecar.lifecycle;

import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * Activates {@link RustSidecarLifecycleManager} only when
 * {@code marketdata.rust-sidecar.enabled=true}. Kept as an explicit {@link Condition}
 * (rather than {@code @ConditionalOnProperty}) so the default (property absent) is
 * safely "disabled" without depending on a matchIfMissing flag being remembered
 * correctly at every call site.
 */
public class RustSidecarEnabledCondition implements Condition {
    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        String value = context.getEnvironment().getProperty("marketdata.rust-sidecar.enabled");
        return Boolean.parseBoolean(value);
    }
}
