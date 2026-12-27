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

import http.client as hc
import http.server
import os
import pathlib
import shutil
import ssl
import subprocess
import tempfile as temp
import threading
import typing as _tp
import unittest

import tracdap.rt.api as trac
import tracdap.rt.launch as launch
import tracdap.rt.metadata as meta

import tracdap.rt._impl.core.logging as _log  # noqa
import tracdap.rt._impl.core.plugins as _plugins  # noqa
import tracdap.rt._impl.core.config_parser as _cfg  # noqa


class _LocalHttpsServer(http.server.ThreadingHTTPServer):
    daemon_threads = True


class HttpExtensionModel(trac.TracModel):

    TEST_CASE: unittest.TestCase = None

    def define_parameters(self) -> _tp.Dict[str, trac.ModelParameter]:
        return trac.define_parameters(
            trac.P("download_path", trac.STRING, "URL path of the file to download"),
            trac.P("first_line", trac.STRING, "Expected first line of content")
        )

    def define_inputs(self) -> _tp.Dict[str, trac.ModelInputSchema]:
        return {}

    def define_outputs(self) -> _tp.Dict[str, trac.ModelOutputSchema]:
        return {}

    def define_resources(self) -> _tp.Optional[_tp.Dict[str, trac.ModelResource]]:

        return {
            "http_test": trac.define_external_system(
                protocol="http",
                client_type=hc.HTTPSConnection)
        }

    def run_model(self, ctx: trac.TracContext):

        download_path = ctx.get_parameter("download_path")
        expected_first_line = ctx.get_parameter("first_line")

        with ctx.get_external_system("http_test", hc.HTTPSConnection) as http_test:

            http_test.connect()
            http_test.request("GET", download_path)

            response = http_test.getresponse()
            response_data = response.read()
            self.TEST_CASE.assertEqual(200, response.status)
            response_text = response_data.decode("utf-8")
            actual_first_line = response_text.splitlines()[0]

            # End to end check, the file was downloaded successfully
            self.TEST_CASE.assertEqual(expected_first_line, actual_first_line)


class HttpExtensionTest(unittest.TestCase):

    DOWNLOAD_PATH = "/test/readme.md"
    FIRST_LINE = "# ![TRAC: The modern model platform](doc/_images/tracmmp_horizontal_400.png)"
    RESPONSE_BODY = (FIRST_LINE + "\n\nTest content\n").encode("utf-8")

    @classmethod
    def setUpClass(cls) -> None:
        _log.configure_logging()
        _plugins.PluginManagerImpl.register_trac_extensions()

    def setUp(self) -> None:

        if "CI" not in os.environ and shutil.which("openssl") is None:
            self.skipTest("openssl is required to generate local TLS test certificate")

        self.temp_dir = temp.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        cert_file, key_file = self._generate_self_signed_cert(pathlib.Path(self.temp_dir.name))
        self._server, self._server_thread, port = self._start_https_server(cert_file, key_file)
        self.addCleanup(self._stop_https_server)

        HttpExtensionModel.TEST_CASE = self

        sys_config = _cfg.RuntimeConfig()
        sys_config.properties["storage.default.location"] = "storage_1"
        sys_config.properties["storage.default.format"] = "CSV"
        sys_config.properties["network.ssl.caCertificates"] = cert_file.name

        sys_config.resources["storage_1"] = meta.ResourceDefinition(
            resourceType=meta.ResourceType.INTERNAL_STORAGE,
            protocol="LOCAL",
            properties={"rootPath": str(self.temp_dir.name)})

        sys_config.resources["http_test"] = meta.ResourceDefinition(
            resourceType=meta.ResourceType.EXTERNAL_SYSTEM,
            protocol="http",
            properties={
                "host": "127.0.0.1",
                "port": str(port),
                "tls": "true"
            })

        job_config = _cfg.JobConfig(job=meta.JobDefinition(
            runModel=meta.RunModelJob(
                parameters={  # noqa
                    "download_path": self.DOWNLOAD_PATH,
                    "first_line": self.FIRST_LINE
                }
            )
        ))

        self.sys_config = sys_config
        self.job_config = job_config

    @staticmethod
    def _generate_self_signed_cert(cert_dir: pathlib.Path) -> _tp.Tuple[pathlib.Path, pathlib.Path]:

        cert_file = cert_dir.joinpath("test_cert.pem")
        key_file = cert_dir.joinpath("test_key.pem")

        proc = subprocess.run([
            "openssl", "req", "-new", "-newkey", "rsa:2048", "-days", "1",
            "-nodes", "-x509", "-out", str(cert_file), "-keyout", str(key_file),
            "-subj", "/CN=127.0.0.1",
            "-addext", "subjectAltName = IP:127.0.0.1,DNS:localhost",
            "-addext", "keyUsage = keyEncipherment, dataEncipherment, digitalSignature",
            "-addext", "extendedKeyUsage = serverAuth"
        ], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)

        if proc.returncode != 0:
            raise RuntimeError(f"openssl failed (exit {proc.returncode}): {proc.stderr.strip()}")

        return cert_file, key_file

    @classmethod
    def _start_https_server(cls, cert_file: pathlib.Path, key_file: pathlib.Path):

        expected_path = cls.DOWNLOAD_PATH
        response_body = cls.RESPONSE_BODY

        class _Handler(http.server.BaseHTTPRequestHandler):

            def do_GET(self):  # noqa
                if self.path == expected_path:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/plain; charset=utf-8")
                    self.send_header("Content-Length", str(len(response_body)))
                    self.end_headers()
                    self.wfile.write(response_body)
                else:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()

            def log_message(self, format, *args):  # noqa
                pass

        server = _LocalHttpsServer(("127.0.0.1", 0), _Handler)
        try:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))
            server.socket = context.wrap_socket(server.socket, server_side=True)
            port = server.server_address[1]

            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            thread.start()
        except BaseException:
            server.server_close()
            raise

        return server, thread, port

    def _stop_https_server(self):
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server_thread.join(timeout=5)
            self._server = None
            self._server_thread = None

    def _write_config(self, config_obj, config_file):
        with open(self._config_path(config_file), "wt") as stream:
            sys_config_json = _cfg.ConfigQuoter.quote(config_obj, "json")
            stream.write(sys_config_json)

    def _config_path(self, config_file):
        return pathlib.Path(self.temp_dir.name).joinpath(config_file)

    def test_http_connect_ok(self):

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        launch.launch_model(
            HttpExtensionModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"))
