from bring.queues import BankedSpscQueue


def main():
    var q = BankedSpscQueue[Int, 8].create()
    var local = 0
    var retained = Pointer(to=local)

    def keep(mut slot: Int) {mut retained}:
        retained = Pointer(to=slot)

    _ = q.writer.try_fill_slot(keep)
    print(retained[])
