"""Window maths, next eligible time and priority ordering: pure functions, plain numbers."""
import random
from datetime import time

import pytest

from dispatcher.scheduling import (KLASS_CALLBACK, default_close_margin, KLASS_FRESH, KLASS_RETRY, NEVER, RetryPolicy, Window,
                                   decide_next, intersect, is_open, next_open, priority_key,
                                   window_from_dict)

from .helpers import FRI, MON, REGULATORY, SAT, SUN, THU, ist

MON_SAT = window_from_dict({"start": "10:00", "end": "19:00", "days": ["mon", "tue", "wed", "thu", "fri", "sat"]})
MON_FRI = window_from_dict({"start": "09:30", "end": "18:00", "days": ["mon", "tue", "wed", "thu", "fri"]})
POLICY = RetryPolicy(60, 60, 15)


# ---------------------------------------------------------------- is_open (R1)
class TestIsOpen:
    def test_start_inclusive_end_exclusive(self):
        assert not is_open(ist(THU, 9, 59, 59), MON_SAT)
        assert is_open(ist(THU, 10, 0, 0), MON_SAT)
        assert is_open(ist(THU, 18, 59, 59), MON_SAT)
        assert not is_open(ist(THU, 19, 0, 0), MON_SAT)

    def test_closed_on_days_not_listed(self):
        assert not is_open(ist(SUN, 12), MON_SAT)
        assert is_open(ist(SAT, 12), MON_SAT)

    def test_margin_only_shrinks_the_closing_end(self):
        assert is_open(ist(THU, 10, 0, 0), MON_SAT, margin_s=30)           # opening unaffected
        assert is_open(ist(THU, 18, 59, 29), MON_SAT, margin_s=30)
        assert not is_open(ist(THU, 18, 59, 30), MON_SAT, margin_s=30)

    def test_regulatory_window_caps_a_wider_campaign_window(self):
        wide = Window(time(7, 0), time(23, 0))
        eff = intersect(wide, REGULATORY)
        assert (eff.start, eff.end) == (time(9, 0), time(21, 0))
        assert not is_open(ist(THU, 8, 59), eff) and is_open(ist(THU, 9, 0), eff)
        assert is_open(ist(THU, 20, 59), eff) and not is_open(ist(THU, 21, 0), eff)

    def test_intersect_days(self):
        eff = intersect(MON_SAT, MON_FRI)
        assert eff.days == MON_FRI.days
        assert (eff.start, eff.end) == (time(10, 0), time(18, 0))


# ---------------------------------------------------------------- next_open
class TestNextOpen:
    def test_inside_window_returns_same_instant(self):
        t = ist(THU, 12, 34, 56)
        assert next_open(t, MON_SAT) == t

    def test_before_opening_waits_for_today(self):
        assert next_open(ist(THU, 7), MON_SAT) == ist(THU, 10)

    def test_after_closing_waits_for_tomorrow(self):
        assert next_open(ist(THU, 19, 0, 0), MON_SAT) == ist(FRI, 10)
        assert next_open(ist(THU, 23, 59), MON_SAT) == ist(FRI, 10)

    def test_saturday_evening_skips_sunday(self):
        assert next_open(ist(SAT, 20), MON_SAT) == ist(MON, 10)

    def test_friday_evening_skips_the_weekend_for_weekday_campaigns(self):
        assert next_open(ist(FRI, 18, 0, 0), MON_FRI) == ist(MON, 9, 30)

    def test_sunday_midday_waits_until_monday(self):
        assert next_open(ist(SUN, 12), MON_SAT) == ist(MON, 10)

    def test_margin_pushes_the_last_seconds_to_the_next_day(self):
        assert next_open(ist(THU, 18, 59, 40), MON_SAT, margin_s=30) == ist(FRI, 10)
        assert next_open(ist(THU, 18, 59, 0), MON_SAT, margin_s=30) == ist(THU, 18, 59, 0)

    def test_window_that_never_opens(self):
        assert next_open(ist(THU, 12), Window(time(10), time(11), frozenset())) is None
        assert next_open(ist(THU, 12), Window(time(10), time(10), frozenset(range(7)))) is None


# ---------------------------------------------------------------- decide_next (R4-R7, R9)
def step(status="no_answer", disposition=None, attempts=1, ended=ist(THU, 12), callback_at=None,
         window=MON_SAT, max_attempts=3, margin=0.0):
    return decide_next(status=status, disposition=disposition, callback_at=callback_at, ended_at=ended,
                       attempts=attempts, max_attempts=max_attempts, policy=POLICY, window=window,
                       margin_s=margin)


class TestDecideNext:
    @pytest.mark.parametrize("disp", ["interested", "not_interested", "wrong_number", "dnd"])
    def test_terminal_dispositions_complete_the_lead(self, disp):
        assert step("completed", disp).final == "completed"

    def test_terminal_beats_exhausted_on_the_last_attempt(self):       # R9 precedence
        assert step("completed", "interested", attempts=3).final == "completed"

    def test_third_non_terminal_attempt_exhausts(self):
        assert step("no_answer", attempts=3).final == "exhausted"
        assert step("failed", attempts=3).final == "exhausted"

    def test_callback_on_the_last_attempt_exhausts_instead_of_waiting(self):
        assert step("completed", "callback_requested", attempts=3,
                    callback_at=ist(THU, 14)).final == "exhausted"

    @pytest.mark.parametrize("status,minutes", [("no_answer", 60), ("busy", 60), ("failed", 15)])
    def test_retry_delay_is_measured_from_ended_at(self, status, minutes):
        s = step(status, ended=ist(THU, 12, 0, 0))
        assert (s.final, s.klass) == (None, KLASS_RETRY)
        assert s.due_at == ist(THU, 12, 0, 0) + minutes * 60

    def test_retry_that_lands_after_closing_moves_to_next_opening(self):
        s = step("no_answer", ended=ist(THU, 18, 30))        # +60min = 19:30, closed
        assert s.due_at == ist(FRI, 10)

    def test_retry_that_lands_inside_the_closing_margin_moves_to_next_opening(self):
        s = step("failed", ended=ist(THU, 18, 44, 40), margin=30)    # +15min = 18:59:40
        assert s.due_at == ist(FRI, 10)

    def test_callback_inside_window_is_due_exactly_at_callback_at(self):
        s = step("completed", "callback_requested", callback_at=ist(THU, 15, 15), ended=ist(THU, 14, 40))
        assert (s.final, s.klass, s.due_at) == (None, KLASS_CALLBACK, ist(THU, 15, 15))

    def test_callback_outside_window_waits_for_next_opening(self):
        s = step("completed", "callback_requested", callback_at=ist(THU, 21, 24), ended=ist(THU, 17, 57))
        assert s.due_at == ist(FRI, 10)

    def test_callback_on_sunday_waits_for_monday_for_a_mon_sat_campaign(self):
        s = step("completed", "callback_requested", callback_at=ist(SUN, 11), ended=ist(SAT, 18))
        assert s.due_at == ist(MON, 10)

    def test_callback_has_no_retry_delay_on_top(self):
        s = step("completed", "callback_requested", callback_at=ist(THU, 13), ended=ist(THU, 12, 30))
        assert s.due_at == ist(THU, 13)

    def test_unknown_status_falls_back_to_the_default_delay(self):
        assert step("weird").due_at == ist(THU, 13)

    def test_campaign_that_never_opens_parks_the_lead(self):
        s = step(window=Window(time(10), time(19), frozenset()))
        assert s.final is None and s.due_at == NEVER


# ---------------------------------------------------------------- priority (R6)
class TestPriority:
    def test_callbacks_before_retries_before_fresh_even_if_they_became_due_later(self):
        keys = [
            priority_key(KLASS_FRESH, 0, 1, "c", "fresh"),
            priority_key(KLASS_RETRY, 100.0, 2, "c", "retry"),
            priority_key(KLASS_CALLBACK, 900.0, 3, "c", "callback"),
        ]
        assert [k[-1] for k in sorted(keys)] == ["callback", "retry", "fresh"]

    def test_within_a_class_the_longest_waiting_goes_first(self):
        keys = [priority_key(KLASS_CALLBACK, 500.0, 1, "c", "late"),
                priority_key(KLASS_CALLBACK, 100.0, 2, "c", "early")]
        assert sorted(keys)[0][-1] == "early"

    def test_fresh_leads_interleave_across_campaigns_by_csv_position(self):
        keys = [priority_key(KLASS_FRESH, 0, 2, "c_a", "a2"), priority_key(KLASS_FRESH, 0, 1, "c_b", "b1"),
                priority_key(KLASS_FRESH, 0, 1, "c_a", "a1")]
        assert [k[-1] for k in sorted(keys)] == ["a1", "b1", "a2"]


# ---------------------------------------------------------------- closing margin
class TestCloseMargin:
    @pytest.mark.parametrize("speed", [1, 100, 600, 1200, 2400, 10_000])
    def test_margin_stays_in_a_safe_band_at_any_speed(self, speed):
        assert 15 <= default_close_margin(speed) <= 45

    def test_margin_grows_with_speed_until_the_cap(self):
        assert default_close_margin(600) < default_close_margin(1200) <= default_close_margin(2400)

    @pytest.mark.parametrize("speed", [600, 1200, 2400])
    def test_a_callback_due_in_the_last_minute_is_still_dialled_that_day(self, speed):
        """Regression: a 60 s margin pushed a callback due at 20:29:00 (window end 20:30) to tomorrow."""
        margin = default_close_margin(speed)
        win = window_from_dict({"start": "11:00", "end": "20:30"})
        due = ist(THU, 20, 29, 0)
        assert next_open(due, win, margin) == due
        assert is_open(due, win, margin)
