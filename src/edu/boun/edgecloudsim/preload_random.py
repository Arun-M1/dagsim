"""Match java.util.Random so Python and Java can share preload placements."""


class PreloadRandom:
    def __init__(self, seed):
        self.state = (int(seed) ^ 0x5DEECE66D) & ((1 << 48) - 1)

    def bits(self, count):
        self.state = (self.state * 0x5DEECE66D + 0xB) & ((1 << 48) - 1)
        return self.state >> (48 - count)

    def index(self, bound):
        if bound <= 0:
            raise ValueError("Preload requires at least one valid destination")
        if bound & (bound - 1) == 0:
            return (bound * self.bits(31)) >> 31
        while True:
            bits = self.bits(31)
            value = bits % bound
            # Java nextInt rejects values that would overflow its signed int.
            if bits - value + bound - 1 < (1 << 31):
                return value

    def choose(self, edge_actions, cloud_actions):
        if edge_actions and cloud_actions:
            choices = edge_actions if self.bits(1) else cloud_actions
        else:
            choices = edge_actions or cloud_actions
        return int(choices[self.index(len(choices))])
