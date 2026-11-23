from bring.queues import RotatingMaskedMpmcQueue


def main() raises:
    var q = RotatingMaskedMpmcQueue[Int, 32, 2, 2].create()

    def make() raises -> Int:
        raise Error("unfilled ticket")

    _ = q.writers[0].try_emplace(make)
