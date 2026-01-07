import simulation


def run_simulation() -> None:
    settings = simulation.Settings(
        n_clusters=4,
        n_shards=10,
        n_ticks=200,
    )
    simulation_manager = simulation.SimulationManager(
        settings=settings
    )
    simulation_manager.run()


if __name__ == "__main__":
    run_simulation()
