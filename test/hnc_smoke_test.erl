-module(hnc_smoke_test).

-behaviour(hnc_worker).
-export([run/0, start_link/1, get_modules/0]).

get_modules() -> [?MODULE].
start_link(_) -> {ok, spawn_link(fun loop/0)}.
loop() -> receive _ -> loop() end.

run() ->
    {ok, _} = application:ensure_all_started(hnc),
    test_checkout_timeout(),
    test_on_return_kill_after_timeout(),
    test_on_return_kill_after_finishes_in_time(),
    test_sweep_idle(),
    test_cancel_timer_on_assign(),
    io:format("ALL SMOKE TESTS PASSED~n"),
    ok.

test_checkout_timeout() ->
    io:format("checkout_timeout... "),
    {ok, _} = hnc:start_pool(p1, #{size => {1, 1}}, ?MODULE, undefined),
    %% Saturate the pool then issue a checkout with a short timeout.
    _W = hnc:checkout(p1),
    Self = self(),
    Pid = spawn(fun () ->
        try hnc:checkout(p1, 100) of
            _ -> Self ! {Self, unexpected_ok}
        catch
            exit:timeout -> Self ! {Self, got_timeout};
            E:R -> Self ! {Self, {E, R}}
        end
    end),
    receive
        {Self, got_timeout} -> ok;
        {Self, Other} -> error({wrong_outcome, Other})
    after 1000 ->
        exit(Pid, kill),
        error(checkout_did_not_return)
    end,
    %% Pool should still be functional after the timeout.
    #{out := 1} = hnc:pool_status(p1),
    ok = hnc:stop_pool(p1),
    io:format("ok~n").

test_on_return_kill_after_timeout() ->
    io:format("on_return kill_after (slow fun)... "),
    Self = self(),
    OnReturn = {fun (_W) ->
        Self ! returner_started,
        timer:sleep(2000)
    end, 100},
    {ok, _} = hnc:start_pool(p2, #{size => {1, 1}, on_return => OnReturn}, ?MODULE, undefined),
    WRef = hnc:checkout(p2),
    ok = hnc:checkin(WRef),
    receive returner_started -> ok after 500 -> error(returner_never_ran) end,
    %% kill_after(100) should kill the returner before its 2000ms sleep finishes.
    %% The pool should detect the dead returner and recreate the worker.
    timer:sleep(500),
    %% Should be able to checkout a fresh worker from the pool.
    WRef2 = hnc:checkout(p2, 1000),
    ok = hnc:checkin(WRef2),
    ok = hnc:stop_pool(p2),
    io:format("ok~n").

test_on_return_kill_after_finishes_in_time() ->
    io:format("on_return kill_after (fast fun)... "),
    Self = self(),
    OnReturn = {fun (_W) ->
        Self ! returner_ran,
        ok
    end, 5000},
    {ok, _} = hnc:start_pool(p3, #{size => {1, 1}, on_return => OnReturn}, ?MODULE, undefined),
    WRef = hnc:checkout(p3),
    ok = hnc:checkin(WRef),
    receive returner_ran -> ok after 500 -> error(returner_never_ran) end,
    %% Worker should be back to idle, kill_after watchdog should not fire.
    timer:sleep(200),
    WRef2 = hnc:checkout(p3, 1000),
    ok = hnc:checkin(WRef2),
    ok = hnc:stop_pool(p3),
    io:format("ok~n").

test_sweep_idle() ->
    io:format("sweep_idle (linger)... "),
    {ok, _} = hnc:start_pool(p4, #{size => {1, 5}, linger => {50, 100}}, ?MODULE, undefined),
    timer:sleep(100),
    Refs = [hnc:checkout(p4) || _ <- lists:seq(1, 3)],
    [ok = hnc:checkin(R) || R <- Refs],
    %% Allow returners to settle, then wait through several sweep intervals.
    timer:sleep(700),
    %% min=1, so 1 worker remains idle and 2 should be reaped.
    #{idle := 1, out := 0} = hnc:pool_status(p4),
    ok = hnc:stop_pool(p4),
    io:format("ok~n").

test_cancel_timer_on_assign() ->
    io:format("waiter timer cancelled when assigned... "),
    {ok, _} = hnc:start_pool(p5, #{size => {1, 1}}, ?MODULE, undefined),
    Holder = self(),
    WRef = hnc:checkout(p5),
    %% Spawn a waiter with a long checkout timeout. It will queue, then we'll
    %% release the worker, which should assign it to the waiter and cancel its
    %% timer (exercising cancel_timer with a real reference).
    Self = self(),
    Waiter = spawn_link(fun () ->
        WRef2 = hnc:checkout(p5, 30000),
        Self ! {Self, got_worker},
        ok = hnc:checkin(WRef2),
        Holder ! waiter_done
    end),
    timer:sleep(100),
    ok = hnc:checkin(WRef),
    receive {Self, got_worker} -> ok after 1000 -> error(waiter_never_assigned) end,
    receive waiter_done -> ok after 1000 -> error(waiter_never_finished) end,
    %% No spurious checkout_timeout messages should arrive after assignment.
    receive
        {checkout_timeout, _, _} -> error(stale_timeout_delivered)
    after 200 ->
        ok
    end,
    unlink(Waiter),
    ok = hnc:stop_pool(p5),
    io:format("ok~n").
