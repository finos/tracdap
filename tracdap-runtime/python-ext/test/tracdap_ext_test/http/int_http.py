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
            self.TEST_CASE.assertEqual(200, response.status)
            response_data = response.read()
            response_text = response_data.decode("utf-8")
            actual_first_line = response_text.splitlines()[0]

            # End to end check, the file was downloaded successfully
            self.TEST_CASE.assertEqual(expected_first_line, actual_first_line)


class HttpExtensionTest(unittest.TestCase):

    CERT_FILE = "http_test_cert.pem"
    KEY_FILE = "http_test_key.pem"
    DOWNLOAD_PATH = "/test/readme.md"
    FIRST_LINE = "# TRAC HTTP extension test content"

    _server_temp_dir: temp.TemporaryDirectory = None
    _server: http.server.ThreadingHTTPServer = None
    _server_thread: threading.Thread = None
    _server_port: int = None
    _cert_path: pathlib.Path = None

    @classmethod
    def setUpClass(cls) -> None:
        _log.configure_logging()
        _plugins.PluginManagerImpl.register_trac_extensions()

        openssl_bin = shutil.which("openssl")
        if openssl_bin is None:
            if "CI" in os.environ:
                raise RuntimeError("openssl is required to run HttpExtensionTest in CI")
            raise unittest.SkipTest("openssl is required for local HTTPS test server")

        cls._server_temp_dir = temp.TemporaryDirectory()
        temp_path = pathlib.Path(cls._server_temp_dir.name)
        cls._cert_path = temp_path.joinpath(cls.CERT_FILE)
        key_path = temp_path.joinpath(cls.KEY_FILE)

        subprocess.run([
            openssl_bin, "req", "-new", "-newkey", "rsa:2048", "-days", "1",
            "-nodes", "-x509", "-out", str(cls._cert_path), "-keyout", str(key_path),
            "-subj", "/C=US/ST=State/L=City/O=Org/CN=localhost",
            "-addext", "subjectAltName = DNS:localhost,IP:127.0.0.1",
            "-addext", "keyUsage = keyEncipherment, dataEncipherment, digitalSignature",
            "-addext", "extendedKeyUsage = serverAuth"
        ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

        expected_path = cls.DOWNLOAD_PATH
        body = f"{cls.FIRST_LINE}\nSecond line of test content\n".encode("utf-8")

        class _TestHandler(http.server.BaseHTTPRequestHandler):

            def do_GET(self):  # noqa
                if self.path != expected_path:
                    self.send_response(404)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format, *args):  # noqa
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _TestHandler)
        server.daemon_threads = True

        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ssl_context.load_cert_chain(str(cls._cert_path), str(key_path))
        server.socket = ssl_context.wrap_socket(server.socket, server_side=True)

        cls._server = server
        cls._server_port = server.server_address[1]
        cls._server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        cls._server_thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        if cls._server is not None:
            cls._server.shutdown()
            cls._server.server_close()
            cls._server = None
        if cls._server_thread is not None:
            cls._server_thread.join(timeout=5)
            cls._server_thread = None
        if cls._server_temp_dir is not None:
            cls._server_temp_dir.cleanup()
            cls._server_temp_dir = None

    def setUp(self) -> None:

        self.temp_dir = temp.TemporaryDirectory()
        shutil.copy(self._cert_path, self._config_path(self.CERT_FILE))

        HttpExtensionModel.TEST_CASE = self

        sys_config = _cfg.RuntimeConfig()
        sys_config.properties["storage.default.location"] = "storage_1"
        sys_config.properties["storage.default.format"] = "CSV"
        sys_config.properties["network.ssl.caCertificates"] = self.CERT_FILE

        sys_config.resources["storage_1"] = meta.ResourceDefinition(
            resourceType=meta.ResourceType.INTERNAL_STORAGE,
            protocol="LOCAL",
            properties={"rootPath": str(self.temp_dir.name)})

        sys_config.resources["http_test"] = meta.ResourceDefinition(
            resourceType=meta.ResourceType.EXTERNAL_SYSTEM,
            protocol="http",
            properties={
                "host": "127.0.0.1",
                "port": str(self._server_port),
                "tls": "true"
            })

        download_path = self.DOWNLOAD_PATH
        first_line = self.FIRST_LINE

        job_config = _cfg.JobConfig(job=meta.JobDefinition(
            runModel=meta.RunModelJob(
                parameters={  # noqa
                    "download_path": download_path,
                    "first_line": first_line
                }
            )
        ))

        self.sys_config = sys_config
        self.job_config = job_config

    def tearDown(self):
        self.temp_dir.cleanup()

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
