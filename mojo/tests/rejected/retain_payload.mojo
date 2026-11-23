from bring.buffers import RecordBankedSpscByteRing
from std.collections import ImmSpan, Span


def main():
    var ring = RecordBankedSpscByteRing[128, 2].create()
    var backing: List[UInt8] = [0]
    var retained = Span(backing).as_imm()

    def keep(record: ImmSpan[UInt8, _]) {mut retained}:
        retained = record

    _ = ring.reader.try_consume(keep)
    print(retained[0])
