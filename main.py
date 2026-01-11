import simulation


def run_simulation() -> None:
    settings = simulation.Settings()
    simulation_manager = simulation.SimulationManager(settings=settings)
    simulation_manager.run()


if __name__ == "__main__":
    run_simulation()
