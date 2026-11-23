from bring.queues import SpmcBroadcastQueue


def main():
    var q = SpmcBroadcastQueue[Int, 8].create()
    var joined = q.subscriptions.try_subscribe()
    var reader = joined.take()
    var local = 0
    var retained = Pointer(to=local).as_imm()

    def keep[o: ImmOrigin](ref[o] slot: Int) {mut retained}:
        retained = Pointer(to=slot)

    _ = reader.try_consume_ref(keep)
    print(retained[])
