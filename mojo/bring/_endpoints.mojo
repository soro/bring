"""The two unique roles returned by an SPSC constructor."""


@fieldwise_init
struct SpscEndpoints[W: Movable & Deinitable, R: Movable & Deinitable](Movable):
    var writer: Self.W
    var reader: Self.R

    def split(deinit self, use: Some[def(var Self.W, var Self.R)]):
        """Transfer ownership of each endpoint to a separate argument of use."""
        use(self.writer^, self.reader^)
