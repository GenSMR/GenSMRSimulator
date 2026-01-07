from simulation.gen_infrastructure.activation import Activation
from simulation.gen_infrastructure.execution.execution_follower import ExecutionFollower


class FollowerSpoilers(ExecutionFollower):
    @ExecutionFollower._process_payload.register
    def _discard_continuation(self, payload: Activation) -> bool:
        """
        Sometimes continuations are accepted when a leader turns into a follower immediately after sending them.
        or even if they sat for a long time in the queue.
        """
        return False

    def _resume_current_order_proposal_execution(self) -> bool:
        for entry in self._current_order_proposal.ordered_activations:
            self._process_activation(Activation.create_from_metadata(entry.activation_metadata))
        return True
