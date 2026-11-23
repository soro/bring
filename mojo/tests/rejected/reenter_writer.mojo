from bring.queues import BankedSpscQueue, SpscBatch


def main():
    var q = BankedSpscQueue[UInt64, 8].create()
    ref writer = q.writer

    def reenter[o: MutOrigin](mut batch: SpscBatch[UInt64, o]) {mut writer}:
        _ = writer.try_push(1)
        _ = batch.push(2)

    _ = writer.produce_up_to(2, reenter)
