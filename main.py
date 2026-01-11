import os
from random import randbytes
from typing import Any

import numpy
import simulation


def save_simulation_results(results: simulation.ResultsManager) -> dict[str, Any]:
    def get_66_pct(diffs: dict[Any, float]) -> float:
        return sorted(diffs.values())[2 * (len(diffs) // 3) - 1]

    throughput = results.tps()
    avg_finality_time = numpy.mean(
        [
            results.leader_finalization_time(block_number)
            for block_number in range(results.settings.n_ticks)
        ]
    )
    guarantee_times = {
        depth: stats.average()
        for depth, stats in results.output.activations.guarantee_times.items()
    }
    leader_follower_diff = {
        block_number: get_66_pct(
            results.get_leader_follower_diff_times(block_number)
        )
        for block_number in range(results.settings.n_ticks)
    }
    return {
        "throughput": throughput,
        "average finality time": avg_finality_time,
        "guarantee times": guarantee_times,
        "leader-follower-diff": leader_follower_diff,
    }


def run_simulation() -> None:
    settings = simulation.Settings()
    simulation_manager = simulation.SimulationManager(settings=settings)
    simulation_manager.run()

    import datetime
    now_str = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    rand_key = f"{now_str}_{randbytes(8).hex()}"
    output_dir = f"output/{rand_key}"
    os.makedirs(output_dir, exist_ok=True)

    # Save results
    results_dict = save_simulation_results(simulation_manager.results)
    import json
    with open(f"{output_dir}/results.json", "w") as f:
        json.dump(results_dict, f, indent=2)

    # Save settings
    with open(f"{output_dir}/settings.json", "w") as f:
        json.dump(settings.model_dump(), f, indent=2)


if __name__ == "__main__":
    run_simulation()
