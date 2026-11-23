from bring.queues import TwoTierSpscQueue


def main():
    var q = TwoTierSpscQueue[Int, 8].create()
    ref writer = q.writer

    def fill(mut slot: Int) {mut writer}:
        _ = writer.try_push(1)
        slot = 2

    _ = writer.try_fill_slot(fill)
