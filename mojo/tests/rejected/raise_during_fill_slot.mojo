from bring.queues import RotatingMaskedMpmcQueue


def main() raises:
    var q = RotatingMaskedMpmcQueue[Int, 8, 2, 2].create()

    def fill(mut slot: Int) raises:
        raise Error("unfinished claim")

    _ = q.writers[0].try_fill_slot(fill)
