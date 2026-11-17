package com.marketdata.instrument.resolver;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.OptionType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.UUID;

@Component
public class InMemoryInstrumentResolver implements InstrumentResolver {

    private static final Logger log = LoggerFactory.getLogger(InMemoryInstrumentResolver.class);

    // Immutable internal lookup state record
    private record ResolverLookupState(
            Map<Long, Instrument> tokenMap,
            Map<String, Instrument> symbolMap,
            Map<String, DerivativeContract> exactOptionMap,
            Map<String, List<DerivativeContract>> chainMap,
            Map<String, List<LocalDate>> expiriesMap
    ) {}

    private final AtomicReference<ResolverLookupState> activeState = new AtomicReference<>(
            new ResolverLookupState(Map.of(), Map.of(), Map.of(), Map.of(), Map.of())
    );
    private final ReentrantReadWriteLock snapshotLock = new ReentrantReadWriteLock(true);

    @Override
    public Optional<Instrument> resolveByToken(long instrumentToken) {
        return Optional.ofNullable(activeState.get().tokenMap().get(instrumentToken));
    }

    @Override
    public <T> T withCurrentInstrument(long instrumentToken, Function<Optional<Instrument>, T> action) {
        snapshotLock.readLock().lock();
        try {
            return action.apply(resolveByToken(instrumentToken));
        } finally {
            snapshotLock.readLock().unlock();
        }
    }

    @Override
    public Optional<Instrument> resolveBySymbol(String tradingSymbol) {
        if (tradingSymbol == null) return Optional.empty();
        return Optional.ofNullable(activeState.get().symbolMap().get(tradingSymbol.trim().toUpperCase()));
    }

    @Override
    public Optional<DerivativeContract> resolveOptionContract(
            String underlying,
            LocalDate expiry,
            BigDecimal strike,
            OptionType optionType
    ) {
        if (underlying == null || expiry == null || strike == null || optionType == null) {
            return Optional.empty();
        }
        String key = buildExactOptionKey(underlying, expiry, strike, optionType);
        return Optional.ofNullable(activeState.get().exactOptionMap().get(key));
    }

    @Override
    public Optional<DerivativeContract> resolveNearestFuture(String underlying, LocalDate targetExpiry) {
        String chainKey = underlying.trim().toUpperCase();
        List<DerivativeContract> list = activeState.get().chainMap().get(chainKey);
        if (list == null) return Optional.empty();

        return list.stream()
                .filter(DerivativeContract::isFuture)
                .filter(c -> !c.expiryDate().isBefore(targetExpiry))
                .min(Comparator.comparing(DerivativeContract::expiryDate));
    }

    @Override
    public List<DerivativeContract> getActiveOptionChain(String underlying, LocalDate expiry) {
        String key = underlying.trim().toUpperCase() + "|" + expiry.toString();
        List<DerivativeContract> chain = activeState.get().chainMap().get(key);
        return chain != null ? chain.stream().filter(DerivativeContract::isOption).toList() : List.of();
    }

    @Override
    public List<DerivativeContract> getActiveFutures(String underlying) {
        List<DerivativeContract> chain = activeState.get().chainMap().get(underlying.trim().toUpperCase());
        return chain != null ? chain.stream().filter(DerivativeContract::isFuture).toList() : List.of();
    }

    @Override
    public List<LocalDate> getAvailableExpiries(String underlying) {
        List<LocalDate> expiries = activeState.get().expiriesMap().get(underlying.trim().toUpperCase());
        return expiries != null ? expiries : List.of();
    }

    @Override
    public UUID getActiveMasterVersion() {
        ResolverLookupState state = activeState.get();
        return state.tokenMap().values().stream()
                .map(Instrument::versionId)
                .filter(Objects::nonNull)
                .findFirst()
                .orElseGet(() -> state.chainMap().values().stream()
                        .flatMap(Collection::stream)
                        .map(DerivativeContract::versionId)
                        .filter(Objects::nonNull)
                        .findFirst()
                        .orElse(null));
    }

    @Override
    public synchronized void reloadCache(List<Instrument> instruments, List<DerivativeContract> derivatives) {
        log.info("Hot-reloading in-memory Instrument Resolver cache (Instruments: {}, Derivatives: {})...",
                instruments.size(), derivatives.size());

        Map<Long, Instrument> newTokenMap = new ConcurrentHashMap<>(instruments.size());
        Map<String, Instrument> newSymbolMap = new ConcurrentHashMap<>(instruments.size());
        Map<String, DerivativeContract> newOptionMap = new ConcurrentHashMap<>(derivatives.size());
        Map<String, List<DerivativeContract>> newChainMap = new ConcurrentHashMap<>();
        Map<String, Set<LocalDate>> newExpiriesBuilder = new ConcurrentHashMap<>();

        for (Instrument inst : instruments) {
            newTokenMap.put(inst.instrumentToken(), inst);
            newSymbolMap.put(inst.tradingSymbol().toUpperCase(), inst);
        }

        for (DerivativeContract deriv : derivatives) {
            String und = deriv.underlying().toUpperCase();
            newExpiriesBuilder.computeIfAbsent(und, k -> new TreeSet<>()).add(deriv.expiryDate());

            if (deriv.isOption()) {
                String exactKey = buildExactOptionKey(deriv.underlying(), deriv.expiryDate(), deriv.strikePrice(), deriv.optionType());
                newOptionMap.put(exactKey, deriv);

                String chainKey = und + "|" + deriv.expiryDate().toString();
                newChainMap.computeIfAbsent(chainKey, k -> new ArrayList<>()).add(deriv);
            } else if (deriv.isFuture()) {
                newChainMap.computeIfAbsent(und, k -> new ArrayList<>()).add(deriv);
            }
        }

        Map<String, List<LocalDate>> finalExpiriesMap = new HashMap<>();
        newExpiriesBuilder.forEach((k, v) -> finalExpiriesMap.put(k, new ArrayList<>(v)));

        // Atomic reference swap: readers experience zero interruption
        snapshotLock.writeLock().lock();
        try {
            activeState.set(new ResolverLookupState(
                    Collections.unmodifiableMap(newTokenMap),
                    Collections.unmodifiableMap(newSymbolMap),
                    Collections.unmodifiableMap(newOptionMap),
                    Collections.unmodifiableMap(newChainMap),
                    Collections.unmodifiableMap(finalExpiriesMap)
            ));
        } finally {
            snapshotLock.writeLock().unlock();
        }

        log.info("Instrument Resolver memory tables successfully swapped. Total cached tokens: {}", newTokenMap.size());
    }

    @Override
    public int totalLoadedInstruments() {
        return activeState.get().tokenMap().size();
    }

    private String buildExactOptionKey(String underlying, LocalDate expiry, BigDecimal strike, OptionType optionType) {
        return underlying.trim().toUpperCase() + "|" + expiry.toString() + "|" + strike.stripTrailingZeros().toPlainString() + "|" + optionType.name();
    }
}