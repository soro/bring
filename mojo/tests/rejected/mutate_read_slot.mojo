from bring.queues import SpmcBroadcastQueue


def main():
    var q = SpmcBroadcastQueue[Int, 8].create()
    var joined = q.subscriptions.try_subscribe()
    var reader = joined.take()

    def change(mut slot: Int):
        slot = 42

    _ = reader.try_consume_ref(change)
