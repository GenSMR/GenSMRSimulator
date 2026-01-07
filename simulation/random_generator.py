import numpy


class FloatGenerator:
    def __init__(
        self,
        desired_mean: float,
        desired_deviation: float,
        seed: int
    ) -> None:
        desired_mean_squared = desired_mean ** 2
        desired_variance = desired_deviation ** 2
        self._mean: float = numpy.log(
            desired_mean_squared / numpy.sqrt(
                desired_variance +
                desired_mean_squared
            )
        )
        self._sigma: float = numpy.sqrt(
            numpy.log(
                1 +
                desired_variance / desired_mean_squared
            )
        )
        self._random_generator = numpy.random.default_rng(seed)

    def next(self, factor: float = 1.0) -> float:
        return self._random_generator.lognormal(
            mean=self._mean,
            sigma=self._sigma
        ) * factor


class IntegerGenerator:
    def __init__(self, seed: int, mean: int) -> None:
        self._mean = mean
        self._random_generator = numpy.random.default_rng(seed)

    def next(self) -> int:
        return self._random_generator.poisson(lam=self._mean)
