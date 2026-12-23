from typing import Any

import dranspose.replay
from dranspose.event import EventData, ResultData
from dranspose.replay import replay


class EventNumberWorker:
    def __init__(self, **kwargs: Any) -> None:
        pass

    def process_event(self, event: EventData, *args: Any, **kwargs: Any) -> int:
        return event.event_number


class CollectReducer:
    def __init__(self, **kwargs: Any) -> None:
        self.events: list[int] = []
        self.finished = 0

    def process_result(self, result: ResultData, *args: Any, **kwargs: Any) -> None:
        self.events.append(result.payload)

    def finish(self, *args: Any, **kwargs: Any) -> None:
        self.finished += 1


def run(loop: int) -> CollectReducer:
    replay(
        "tests.test_replay_loop:EventNumberWorker",
        "tests.test_replay_loop:CollectReducer",
        None,
        "examples.dummy.source:FluorescenceSource",
        loop=loop,
    )
    return dranspose.replay.reducer  # type: ignore[return-value]


def test_replay_loop() -> None:
    single = run(1).events
    # one pass: first event is broadcast to both workers, then 1..11
    assert single == [0, 0] + list(range(1, 12))

    looped = run(2)
    # each pass is the identical stream, finish only once at the very end
    assert looped.events == single * 2
    assert looped.finished == 1
