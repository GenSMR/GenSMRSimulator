# GEN Simulation

## Preview

This repo includes the raw logic of the GEN simulator, capable of running different simulations under different settings

## Running a Basic Example

uv sync \
uv run python3 -m main

## Settings

Two settings files are included:
* base_settings_smr_paper.json - A combination of 10 n_shards options with 10 random seed options. Ran by the simulation to show scalability and finality times
* causal_compression_settings.json - A combination of 2 n_shard options (10 or 200) with the true/false flag determining whether continuations are postponed to next block (with respect to their generating activation). Used to show causal compression.

## main

A very basic example of how to run a simulation with default settings

## config

* continent_latency_config.json - Statistics of network latencies as gathered from [Wonder Network](https://wondernetwork.com/pings), used to generate random latencies between clusters in the simulation
* settings.json - An input for the simulation, can be modified to run different scenarios
