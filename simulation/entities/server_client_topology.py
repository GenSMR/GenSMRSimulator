from __future__ import annotations
from pydantic import Field

from simulation.entities.single_activation_generator import \
    SpecificActivationProfile, \
    UnlinkedActivationGenerator
from simulation.entities.base_entities_settings import TopologyTransactionGenerator, EntitiesTopologySettings
from simulation.gen_infrastructure.activation import ActivationMetadata, EntityID


class ServersClientsEntities(EntitiesTopologySettings):
    topology_type: str = Field(
        default="clients_servers",
        description="Type of entities topology",
    )
    n_clients: int = Field(
        ge=1,
        default=100,
        description="Number of shards acting as clients",
    )
    n_servers: int = Field(
        ge=1,
        default=5,
        description="Number of shards acting as servers",
    )

    client_external_activation_settings: SpecificActivationProfile = Field(
        default_factory=SpecificActivationProfile,
        description="Runtime settings for client external activations",
    )
    server_request_activation_settings: SpecificActivationProfile = Field(
        default_factory=SpecificActivationProfile,
        description="Runtime settings for server request activations",
    )
    client_response_activation_settings: SpecificActivationProfile = Field(
        default_factory=SpecificActivationProfile,
        description="Runtime settings for client response activations",
    )

    def total_entities(self) -> int:
        return self.n_clients + self.n_servers

    def get_topology_class(self) -> type[ServersClientsActivationGenerator]:
        return ServersClientsActivationGenerator

    def single_activation_average_time(self) -> float:
        return self.transaction_average_runtime() / self.expected_activation_per_transaction()

    def transaction_average_runtime(self) -> float:
        return (
            self.client_external_activation_settings.average_runtime +
            self.server_request_activation_settings.average_runtime +
            self.client_response_activation_settings.average_runtime
        )

    def expected_activation_per_transaction(self) -> float:
        return 3.0

    def client_runtime_per_transaction(self) -> float:
        return (
            self.client_external_activation_settings.average_runtime +
            self.client_response_activation_settings.average_runtime
        )

    def server_runtime_per_transaction(self) -> float:
        return self.server_request_activation_settings.average_runtime

    def max_client_ext_act_rate(self) -> float:
        return self.n_clients / min(
            self.n_clients / self.client_runtime_per_transaction(),
            self.n_servers / self.server_runtime_per_transaction()
        )

    model_config = {
        "discriminator": "topology_type"
    }


class ServersClientsActivationGenerator(TopologyTransactionGenerator):
    def __init__(
        self,
        entity_ids: list[EntityID],
        topology_settings: ServersClientsEntities,
    ) -> None:
        assert len(entity_ids) == topology_settings.n_clients + topology_settings.n_servers

        super().__init__(
            entity_ids=entity_ids,
            topology_settings=topology_settings,
        )

        self._client_ids = entity_ids[:topology_settings.n_clients]
        self._server_ids = entity_ids[topology_settings.n_clients:]

        self._client_external_activation_generator = UnlinkedActivationGenerator(
            entity_ids=self._client_ids,
            runtime_settings=self.topology_settings.client_external_activation_settings,
            seed=self.topology_settings.random_seed + 1,
        )
        self._server_request_activation_generator = UnlinkedActivationGenerator(
            entity_ids=self._server_ids,
            runtime_settings=self.topology_settings.server_request_activation_settings,
            seed=self.topology_settings.random_seed + 2,
        )
        self._client_response_activation_generator = UnlinkedActivationGenerator(
            entity_ids=[0],
            runtime_settings=self.topology_settings.client_response_activation_settings,
            seed=self.topology_settings.random_seed + 3,
        )

        assert self.expected_entity_relative_runtime(self._client_ids[0]) < \
            self.expected_entity_relative_runtime(self._server_ids[0]), \
            "Clients should have less relative runtime than servers in this topology."

    @property
    def topology_settings(self) -> ServersClientsEntities:
        return self._topology_settings

    def generate_transaction(self, origin: EntityID) -> ActivationMetadata:
        assert origin in self._client_external_activation_generator._entity_ids

        # client [ext] -> server [request] -> client [response]
        client_activation = self._client_external_activation_generator.next()
        server_activation = self._server_request_activation_generator.next()
        response_activation = self._client_response_activation_generator.next()

        # makes sense that the server responds to the client that requested
        client_activation.entity_id = origin
        response_activation.entity_id = origin

        server_activation.add_next_continuation(response_activation)
        client_activation.add_next_continuation(server_activation)
        return client_activation

    def is_eligible_for_external_activation(self, entity_id: EntityID) -> bool:
        return entity_id in self._client_ids

    def expected_entity_runtime_per_transaction(self, entity_id: EntityID) -> float:
        if entity_id in self._client_ids:
            return (
                self.topology_settings.client_external_activation_settings.average_runtime +
                self.topology_settings.client_response_activation_settings.average_runtime
            )
        if entity_id in self._server_ids:
            return self.topology_settings.server_request_activation_settings.average_runtime

        raise KeyError(f"Unknown entity ID: {entity_id}")

    def expected_entity_relative_runtime(self, entity_id):
        if entity_id in self._client_ids:
            total_entities = len(self._client_ids)
        elif entity_id in self._server_ids:
            total_entities = len(self._server_ids)
        else:
            raise KeyError(f"Unknown entity ID: {entity_id}")

        return self.expected_entity_runtime_per_transaction(entity_id) / \
            total_entities

    def _max_tps(self) -> float:
        return min(
            self.topology_settings.n_clients / self.topology_settings.client_runtime_per_transaction(),
            self.topology_settings.n_servers / self.topology_settings.server_runtime_per_transaction()
        )

    def _total_entities_eligible_for_external_activations(self) -> int:
        return self.topology_settings.n_clients
