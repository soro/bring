from bring.queues import BankedSpscQueue
from std.collections import ImmSpan, Span


def main():
    var q = BankedSpscQueue[UInt64, 16].create()
    var backing: List[UInt64] = [0]
    var retained = Span(backing).as_imm()

    def keep(items: ImmSpan[UInt64, _]) {mut retained}:
        retained = items

    _ = q.reader.consume_batch(8, keep)
    print(retained[0])
