from bring.queues import SpmcBroadcastQueue


def main():
    var q = SpmcBroadcastQueue[Int, 32].create()
    var joined = q.subscriptions.try_subscribe()
    var reader = joined.take()
    var other = reader.copy()
    _ = reader.try_pop()
    _ = other.try_pop()
