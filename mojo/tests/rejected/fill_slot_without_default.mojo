from bring.queues import MaskedMpmcQueue


@fieldwise_init
struct Record(TrivialRegisterPassable):
    var number: Int


def main():
    var q = MaskedMpmcQueue[Record, 8, 1, 1].create()
    _ = q.writers[0].try_emplace(lambda () -> Record: Record(1))

    def fill(mut slot: Record):
        slot.number = 2

    _ = q.writers[0].try_fill_slot(fill)
