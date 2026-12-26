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
from http.client import HTTPConnection

import tracdap.rt.api as trac
import tracdap.rt.exceptions as ex
import tracdap.rt.launch as launch
import tracdap.rt.metadata as meta
import tracdap.rt._impl.runtime as runtime  # noqa
import tracdap.rt._impl.core.config_parser as cfg  # noqa
import tracdap.rt._impl.core.logging as log  # noqa
import tracdap.rt._impl.core.plugins as plugins  # noqa
import tracdap.rt._impl.core.type_system as trac_types  # noqa
import tracdap.rt._impl.core.util as util  # noqa

ROOT_DIR = pathlib.Path(__file__).parent \
    .joinpath("../../../../../..") \
    .resolve()


class _LocalHttpServer(http.server.ThreadingHTTPServer):
    daemon_threads = True


class ExternalSystemModel(trac.TracModel):

    TEST_CASE: unittest.TestCase

    def define_parameters(self) -> _tp.Dict[str, trac.ModelParameter]:

        return trac.define_parameters(
            trac.P("download_path", trac.STRING, "URL path of the file to download"),
            trac.P("first_line", trac.STRING, "Expected first line of content")
        )

    def define_inputs(self) -> _tp.Dict[str, trac.ModelInputSchema]:
        return {}

    def define_outputs(self) -> _tp.Dict[str, trac.ModelOutputSchema]:
        return {}

    def define_resources(self) -> _tp.Dict[str, trac.ModelResource]:

        return {
            "github_content": trac.define_external_system(
                protocol="test-ext-external",
                client_type=HTTPConnection)
        }

    def run_model(self, ctx: trac.TracContext):

        download_path = ctx.get_parameter("download_path")
        expected_first_line = ctx.get_parameter("first_line")

        with ctx.get_external_system("github_content", HTTPConnection, timeout=10) as github_content:

            # Timeout parameter is passed as a client arg, make sure it is being set
            self.TEST_CASE.assertEqual(10, github_content.timeout)

            github_content.connect()
            github_content.request("GET", download_path)

            response = github_content.getresponse()
            response_data = response.read()
            self.TEST_CASE.assertEqual(200, response.status)
            response_text = response_data.decode("utf-8")
            actual_first_line = response_text.splitlines()[0]

            # End to end check, the file was downloaded successfully
            self.TEST_CASE.assertEqual(expected_first_line, actual_first_line)


class ExtExternalSystemTest(unittest.TestCase):

    PLUGIN_PACKAGE = "tracdap_test.rt.ext.plugins"
    DOWNLOAD_PATH = "/test/readme.md"
    FIRST_LINE = "# ![TRAC: The modern model platform](doc/_images/tracmmp_horizontal_400.png)"
    RESPONSE_BODY = (FIRST_LINE + "\n\nTest content\n").encode("utf-8")

    @classmethod
    def setUpClass(cls) -> None:
        log.configure_logging()
        plugins.PluginManagerImpl.register_core_plugins()

        use_tls = "CI" in os.environ or shutil.which("openssl") is not None
        cert_file = None
        key_file = None

        if use_tls:
            cls._cert_dir = temp.TemporaryDirectory()
            cls.addClassCleanup(cls._cert_dir.cleanup)
            cert_file, key_file = cls._generate_self_signed_cert(pathlib.Path(cls._cert_dir.name))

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

        server = _LocalHttpServer(("127.0.0.1", 0), _Handler)
        try:
            if use_tls:
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                context.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))
                server.socket = context.wrap_socket(server.socket, server_side=True)

            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            thread.start()
        except BaseException:
            server.server_close()
            raise

        cls._use_tls = use_tls
        cls._cert_file = cert_file
        cls._server = server
        cls._server_thread = thread
        cls._server_port = port
        cls.addClassCleanup(cls._stop_http_server)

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
    def _stop_http_server(cls) -> None:
        if cls._server is not None:
            cls._server.shutdown()
            cls._server.server_close()
            cls._server_thread.join(timeout=5)
            cls._server = None
            cls._server_thread = None

    def setUp(self) -> None:

        ExternalSystemModel.TEST_CASE = self

        sys_config = cfg.RuntimeConfig()
        sys_config.properties["storage.default.location"] = "storage_1"
        sys_config.properties["storage.default.format"] = "CSV"

        if self._use_tls:
            sys_config.properties["network.ssl.caCertificates"] = str(self._cert_file)

        sys_config.resources["storage_1"] = meta.ResourceDefinition(
            resourceType=meta.ResourceType.INTERNAL_STORAGE,
            protocol="LOCAL",
            properties={"rootPath": str(ROOT_DIR.joinpath("examples/models/python/data"))})

        sys_config.resources["github_content"] = meta.ResourceDefinition(
            resourceType=meta.ResourceType.EXTERNAL_SYSTEM,
            protocol="test-ext-external",
            properties={
                "scheme": "https" if self._use_tls else "http",
                "host": "127.0.0.1",
                "port": str(self._server_port)
            })

        job_config = cfg.JobConfig(job=meta.JobDefinition(
            runModel=meta.RunModelJob(
                parameters={  # noqa
                    "download_path": self.DOWNLOAD_PATH,
                    "first_line": self.FIRST_LINE
                }
            )
        ))

        self.sys_config = sys_config
        self.job_config = job_config

        self.temp_dir = temp.TemporaryDirectory()

    def tearDown(self):
        self.temp_dir.cleanup()

    def _write_config(self, config_obj, config_file):
        with open(self._config_path(config_file), "wt") as stream:
            sys_config_json = cfg.ConfigQuoter.quote(config_obj, "json")
            stream.write(sys_config_json)

    def _config_path(self, config_file):
        return pathlib.Path(self.temp_dir.name).joinpath(config_file)

    def test_use_plugin_ok(self):

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE)

    def test_supported_types_none(self):

        self.sys_config.resources["github_content"].properties["supported_types_none"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))

    def test_supported_types_empty(self):

        self.sys_config.resources["github_content"].properties["supported_types_empty"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))

    def test_supported_types_bad_list(self):

        self.sys_config.resources["github_content"].properties["supported_types_bad_list"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))

    def test_supported_types_bad_entry(self):

        self.sys_config.resources["github_content"].properties["supported_types_bad_entry"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))

    def test_supported_args_bad_dict(self):

        self.sys_config.resources["github_content"].properties["supported_args_bad_dict"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))

    def test_supported_args_bad_key(self):

        self.sys_config.resources["github_content"].properties["supported_args_bad_key"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))

    def test_supported_args_bad_value(self):

        self.sys_config.resources["github_content"].properties["supported_args_bad_value"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))

    def test_create_client_none(self):

        self.sys_config.resources["github_content"].properties["create_client_none"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))

    def test_create_client_wrong_type(self):

        self.sys_config.resources["github_content"].properties["create_client_wrong_type"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))

    def test_close_client_return_something(self):

        self.sys_config.resources["github_content"].properties["close_client_return_something"] = "true"

        self._write_config(self.sys_config, "sys_config.json")
        self._write_config(self.job_config, "job_config.json")

        self.assertRaises(ex.EPluginConformance, lambda: launch.launch_model(
            ExternalSystemModel,
            self._config_path("job_config.json"),
            self._config_path("sys_config.json"),
            plugin_package=self.PLUGIN_PACKAGE))
