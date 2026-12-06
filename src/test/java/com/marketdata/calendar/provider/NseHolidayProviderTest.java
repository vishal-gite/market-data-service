package com.marketdata.calendar.provider;

import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingHoliday;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NseHolidayProviderTest {

    private final NseHolidayProvider provider = new NseHolidayProvider();

    @Test
    void fixedNationalHolidaysArePresentForAnyYear() {
        List<TradingHoliday> holidays2030 = provider.fetchOfficialHolidays(2030);

        assertTrue(holidays2030.stream().anyMatch(h -> h.holidayDate().equals(LocalDate.of(2030, 1, 26))));
        assertTrue(holidays2030.stream().anyMatch(h -> h.holidayDate().equals(LocalDate.of(2030, 8, 15))));
        assertTrue(holidays2030.stream().anyMatch(h -> h.holidayDate().equals(LocalDate.of(2030, 10, 2))));
        assertTrue(holidays2030.stream().anyMatch(h -> h.holidayDate().equals(LocalDate.of(2030, 12, 25))));
    }

    @Test
    void curatedYearReturnsFullHolidaySetBeyondTheFourFixedHolidays() {
        List<TradingHoliday> holidays2024 = provider.fetchOfficialHolidays(2024);

        // 4 fixed + 10 curated variable holidays for 2024 (R14: previously only 4 total).
        assertEquals(14, holidays2024.size());
        assertTrue(holidays2024.stream().anyMatch(h -> h.holidayDate().equals(LocalDate.of(2024, 3, 25))), "Holi");
        assertTrue(holidays2024.stream().anyMatch(h -> h.holidayDate().equals(LocalDate.of(2024, 11, 1))), "Diwali Laxmi Pujan");
    }

    @Test
    void secondCuratedYearAlsoReturnsFullHolidaySet() {
        List<TradingHoliday> holidays2025 = provider.fetchOfficialHolidays(2025);

        assertEquals(15, holidays2025.size());
        assertTrue(holidays2025.stream().anyMatch(h -> h.holidayDate().equals(LocalDate.of(2025, 10, 21))), "Diwali Laxmi Pujan 2025");
    }

    @Test
    void yearBeyondCuratedBoundaryFallsBackToFixedHolidaysOnlyRatherThanInventingDates() {
        List<TradingHoliday> holidays2027 = provider.fetchOfficialHolidays(2027);

        assertEquals(4, holidays2027.size());
    }

    @Test
    void yearBeforeFirstCuratedYearAlsoFallsBackToFixedHolidaysOnly() {
        List<TradingHoliday> holidays2020 = provider.fetchOfficialHolidays(2020);

        assertEquals(4, holidays2020.size());
    }

    @Test
    void muhuratSpecialSessionDateMatchesThatYearsActualDiwaliLaxmiPujanHoliday() {
        // Regression guard: fetchSpecialSessions previously templated a fixed Nov 1 date into
        // every year regardless of the actual (lunar-calendar-driven) Diwali date, which is
        // wrong for 2025 (Diwali Laxmi Pujan is Oct 21, 2025, not Nov 1).
        List<SpecialTradingSession> sessions2024 = provider.fetchSpecialSessions(2024);
        assertEquals(1, sessions2024.size());
        assertEquals(LocalDate.of(2024, 11, 1), sessions2024.get(0).sessionDate());

        List<SpecialTradingSession> sessions2025 = provider.fetchSpecialSessions(2025);
        assertEquals(1, sessions2025.size());
        assertEquals(LocalDate.of(2025, 10, 21), sessions2025.get(0).sessionDate());
    }

    @Test
    void yearBeyondCuratedBoundaryReturnsNoSpecialSessionsRatherThanInventingOne() {
        assertTrue(provider.fetchSpecialSessions(2027).isEmpty());
    }
}
