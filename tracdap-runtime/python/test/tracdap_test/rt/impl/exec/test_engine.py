#  Licensed to the Fintech Open Source Foundation (FINOS) under one or
#  more contributor license agreements. See the NOTICE file distributed
#  with this work for additional information regarding copyright ownership.
#  FINOS licenses this file to you under the Apache License, Version 2.0
#  (the "License"); you may not use this file except in compliance with the
#  License. You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

import unittest
import unittest.mock as mock

import tracdap.rt.exceptions as ex
import tracdap.rt._impl.core.logging as log  # noqa
import tracdap.rt._impl.exec.engine as engine  # noqa
import tracdap.rt._impl.exec.graph as graph  # noqa


class GraphProcessorTest(unittest.TestCase):

    """
    Drive a graph processor directly, delivering its messages in a chosen order

    Node processors run on their own threads, so on the platform two nodes can complete
    before the graph processor handles the submit_viable_nodes queued by the first one.
    """

    @classmethod
    def setUpClass(cls) -> None:
        log.configure_logging()

    def setUp(self) -> None:

        namespace = graph.NodeNamespace("test_job")

        self.node_a = graph.NodeId("node_a", namespace)
        self.node_b = graph.NodeId("node_b", namespace)
        self.node_c = graph.NodeId("node_c", namespace)

        nodes = {
            self.node_a: engine._EngineNode(graph.NoopNode(self.node_a)),  # noqa
            self.node_b: engine._EngineNode(graph.NoopNode(self.node_b)),  # noqa
            self.node_c: engine._EngineNode(graph.IdentityNode(self.node_c, self.node_a))}  # noqa

        context = engine._EngineContext(  # noqa
            "/engine", "test_job", self.node_c, nodes,
            pending_nodes={self.node_c}, active_nodes={self.node_a, self.node_b})

        self.processor = engine.GraphProcessor(context, mock.Mock(), log.LogProvider())
        self.processor.processors = {self.node_a: "/engine/job/graph/a", self.node_b: "/engine/job/graph/b"}

        self.actors = mock.Mock()
        self.actors.id = "/engine/job/graph"

    def _job_reports(self):

        return [
            call for call in self.actors.send_parent.call_args_list
            if call.args[0] in ("job_succeeded", "job_failed")]

    def _submit_queued_nodes(self):

        submits = [call for call in self.actors.send.call_args_list if call.args[1] == "submit_viable_nodes"]

        for _ in submits:
            engine.GraphProcessor.submit_viable_nodes(self.processor)

        return len(submits)

    def test_failure_reported_once_while_another_node_completes(self):

        error = ex.EModelExec("Node A failed")

        with mock.patch.object(self.processor, "actors", return_value=self.actors):
            engine.GraphProcessor.node_failed(self.processor, self.node_a, error)
            engine.GraphProcessor.node_succeeded(self.processor, self.node_b, None)
            submit_count = self._submit_queued_nodes()

        self.assertEqual(2, submit_count)

        reports = self._job_reports()
        self.assertEqual(1, len(reports))
        self.assertEqual("job_failed", reports[0].args[0])
        self.assertIs(error, reports[0].args[1])

    def test_multiple_errors_reported_once(self):

        with mock.patch.object(self.processor, "actors", return_value=self.actors):
            engine.GraphProcessor.node_failed(self.processor, self.node_a, ex.EModelExec("Node A failed"))
            engine.GraphProcessor.node_failed(self.processor, self.node_b, ex.EModelExec("Node B failed"))
            submit_count = self._submit_queued_nodes()

        self.assertEqual(2, submit_count)

        reports = self._job_reports()
        self.assertEqual(1, len(reports))
        self.assertEqual("job_failed", reports[0].args[0])
        self.assertIn("Job suffered multiple errors", str(reports[0].args[1]))


if __name__ == "__main__":
    unittest.main()
