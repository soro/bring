from bring.queues import SpmcBroadcastQueue


def main():
    var q = SpmcBroadcastQueue[Int, 32].create()
    var joined = q.subscriptions.try_subscribe()
    var reader = joined.take()
    reader^.unsubscribe()
    _ = reader.try_pop()
