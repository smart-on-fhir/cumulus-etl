"""Tests for upload_notes/cli.py"""

import base64
import contextlib
import io
import itertools
import os
import shutil
import tempfile
from unittest import mock

import cumulus_fhir_support as cfs
import ddt

from cumulus_etl import cli, common, errors
from cumulus_etl.upload_notes.labelstudio import Highlight, LabelStudioClient, LabelStudioNote
from tests.utils import AsyncTestCase

# These are pre-computed fake IDs using the salt "1234"
ANON_P1 = "70339b189b5646dab20b2e2e46f8cef66da257e992e04862d2e88e1e1f1b1bd4"
ANON_P2 = "7a3a3360942dbbf6f0f119797db6a5d38cc57dfe8e727fabd5912a3c478b6cc0"
ANON_D1 = "d2f6df5b3d1bde3d6a8c3fde68ef45fb46991b315ac3f5065e4a7aae42f17819"
ANON_D2 = "4b5351bd9334232e8bf6d5dd0bfe65ba519cf68a54da85d289c2009b9b6dc668"
ANON_D3 = "bf1f931f34052b61e3c0ddd290e483b980672db9d6d7705544c0bb130fa7e577"
ANON_43 = "ee448bae9c010410080183e7914151097dd6b927dbd8a58efcf0859fc32907a6"
ANON_44 = "7a1f76190039b872a3016843e1712048cef3787931c000f0ea66b15962ccf65d"


@ddt.ddt
class TestUploadNotes(AsyncTestCase):
    """Tests for high-level upload-notes support."""

    def setUp(self):
        super().setUp()

        tmpdir = tempfile.mkdtemp()
        # Comment out this next line when debugging, to persist directory
        self.addCleanup(shutil.rmtree, tmpdir)

        self.input_path = os.path.join(self.datadir, "simple/input")
        self.phi_path = os.path.join(tmpdir, "phi")
        self.export_path = os.path.join(tmpdir, "export")

        self.token_path = os.path.join(tmpdir, "ls-token.txt")
        cfs.FsPath(self.token_path).write_text("abc123")

        self.ls_client_mock = self.patch(
            "cumulus_etl.upload_notes.cli.LabelStudioClient", spec=LabelStudioClient
        )
        self.ls_client = self.ls_client_mock.return_value

        # Write some initial cached patient mappings, so we can reverse-engineer them
        os.makedirs(self.phi_path)
        cfs.FsPath(f"{self.phi_path}/codebook.json").write_json(
            {
                "version": 1,
                "id_salt": "1234",
            },
        )
        cfs.FsPath(f"{self.phi_path}/codebook-cached-mappings.json").write_json(
            {
                "Patient": {
                    "P1": ANON_P1,
                    "P2": ANON_P2,
                }
            },
        )

    async def run_upload_notes(
        self,
        *extra_args,
        input_path=None,
        phi_path=None,
        anon_docrefs=None,
        docrefs=None,
        philter=None,
        no_philter=None,
        overwrite=False,
        skip_init_checks=True,
        export_to=True,
    ) -> None:
        args = [
            "upload-notes",
            input_path or self.input_path,
            phi_path or self.phi_path,
            "--label-studio-url=https://localhost/labelstudio",
            "--ls-project=21",
            f"--ls-token={self.token_path}",
        ]
        if export_to:
            args += [f"--export-to={self.export_path}"]
        if skip_init_checks:
            args += ["--skip-init-checks"]
        if anon_docrefs:
            args += ["--select-by-anon-csv", anon_docrefs]
        if docrefs:
            args += ["--select-by-csv", docrefs]
        if philter:
            args += ["--philter", philter]
        if no_philter:
            args += ["--no-philter"]
        if overwrite:
            args += ["--overwrite"]
        await cli.main([*args, *extra_args])

    @staticmethod
    def make_docref(
        doc_id: str,
        text: str | None = None,
        content: list[dict] | None = None,
        enc_id: str | None = None,
        patient_id: str | None = None,
        date: str | None = None,
        period_start: str | None = None,
        authors: list[str] | None = None,
    ) -> dict:
        docref = {
            "resourceType": "DocumentReference",
            "id": doc_id,
        }

        if content is None:
            text = text or "What's up doc?"
            content = [
                {
                    "attachment": {
                        "contentType": "text/plain",
                        "data": base64.standard_b64encode(text.encode("utf8")).decode("ascii"),
                    },
                }
            ]
        docref["content"] = content

        enc_id = enc_id or f"enc-{doc_id}"
        docref["context"] = {"encounter": [{"reference": f"Encounter/{enc_id}"}]}

        patient_id = patient_id or "P1"
        docref["subject"] = {"reference": f"Patient/{patient_id}"}

        if date:
            docref["date"] = date

        if period_start:
            docref["context"]["period"] = {"start": period_start}

        if authors:
            docref["author"] = [{"reference": a} for a in authors]

        return docref

    @staticmethod
    def make_dxreport(
        doc_id: str,
        text: str | None = None,
        content: list[dict] | None = None,
        enc_id: str | None = None,
        patient_id: str | None = None,
        date: str | None = None,
        period_start: str | None = None,
        authors: list[str] | None = None,
    ) -> dict:
        dxreport = {
            "resourceType": "DiagnosticReport",
            "id": doc_id,
        }

        if content is None:
            text = text or "What's up doc?"
            content = [
                {
                    "contentType": "text/plain",
                    "data": base64.standard_b64encode(text.encode("utf8")).decode("ascii"),
                },
            ]
        dxreport["presentedForm"] = content

        enc_id = enc_id or f"enc-{doc_id}"
        dxreport["encounter"] = {"reference": f"Encounter/{enc_id}"}

        patient_id = patient_id or "P1"
        dxreport["subject"] = {"reference": f"Patient/{patient_id}"}

        if date:
            dxreport["issued"] = date

        if period_start:
            dxreport["effectivePeriod"] = {"start": period_start}

        if authors:
            dxreport["performer"] = [{"reference": a} for a in authors]

        return dxreport

    @staticmethod
    def make_resource(*args, resource_type: str = "DocumentReference", **kwargs) -> dict:
        if resource_type == "DiagnosticReport":
            return TestUploadNotes.make_dxreport(*args, **kwargs)
        else:
            return TestUploadNotes.make_docref(*args, **kwargs)

    @staticmethod
    def write_id_file(path: str, header: str, ids: list[tuple | str]) -> None:
        """Fills a file with the provided docref ids of (docref_id, patient_id) tuples"""
        lines = [header] + [x if isinstance(x, str) else ",".join(x) for x in ids]
        with open(path, "w", encoding="utf8") as f:
            f.write("\n".join(lines))

    def get_exported_refs(self) -> set[str]:
        dxreports = cfs.read_multiline_json(f"{self.export_path}/DiagnosticReport.ndjson")
        docrefs = cfs.read_multiline_json(f"{self.export_path}/DocumentReference.ndjson")
        return {f"DiagnosticReport/{row['id']}" for row in dxreports} | {
            f"DocumentReference/{row['id']}" for row in docrefs
        }

    def get_pushed_refs(self) -> set[str]:
        notes = self.ls_client.push_tasks.call_args[0][0]
        return set(itertools.chain.from_iterable(n.doc_mappings.keys() for n in notes))

    @staticmethod
    def wrap_note(
        doctype: str,
        text: str,
        first: bool = True,
        date: str | None = None,
        dxreport: bool = False,
        # tuple here is the person's name with their list of roles
        people: list[tuple[str, list[str]]] | None = None,
    ) -> str:
        """Format a note in the expected output format, with header"""
        res_type = "Diagnostic Report" if dxreport else "Document"
        person_type = "Performers" if dxreport else "Authors"

        if people:
            roles = ""
            for person in people:
                roles += f"\n# * {person[0]}"
                for role in person[1]:
                    roles += f"\n#   - {role}"
        else:
            roles = " unknown"

        finalized = ""
        if not first:
            finalized += "\n\n\n"
        finalized += "########################################\n"
        finalized += f"# {res_type}\n"
        finalized += f"# Type: {doctype}\n"
        finalized += f"# Date: {date or 'unknown'}\n"
        finalized += f"# {person_type}:{roles}\n"
        finalized += "########################################\n\n\n"
        finalized += text.strip()
        return finalized

    def mock_athena(self, rows: list[str]):
        tmpdir = self.make_tempdir()
        results = mock.MagicMock()
        results.output_location = f"{tmpdir}/cohort.csv"
        cfs.FsPath(results.output_location).write_text("\n".join(rows))

        # cursor()
        cursor = mock.MagicMock()

        def fake_execute(query):
            if not query.endswith('FROM "cohort__test"'):
                raise ValueError("bad table")
            return results

        cursor.execute.side_effect = fake_execute

        # connection
        conn = mock.MagicMock()
        conn.cursor.return_value = cursor

        # connect()
        connect = self.patch("pyathena.connect")

        def fake_connect(**kwargs):
            if kwargs.get("schema_name") != "db":
                raise ValueError("bad database")
            return conn

        connect.side_effect = fake_connect

    async def test_real_and_fake_docrefs_conflict(self):
        """Verify that you can't pass in both real and fake docrefs"""
        with self.assertRaises(SystemExit) as cm:
            await self.run_upload_notes(anon_docrefs="foo", docrefs="bar")
        self.assertEqual(errors.MULTIPLE_COHORT_ARGS, cm.exception.code)

    async def test_gather_anon_docrefs_from_folder(self):
        with tempfile.NamedTemporaryFile() as file:
            self.write_id_file(
                file.name,
                "docref_id,patient_id",
                [
                    (ANON_43, "patient"),  # patient doesn't matter
                ],
            )
            await self.run_upload_notes(anon_docrefs=file.name)

        self.assertEqual({"DocumentReference/43"}, self.get_exported_refs())
        self.assertEqual({"DocumentReference/43"}, self.get_pushed_refs())

    @ddt.data(
        ("DiagnosticReport", "f201", True),
        ("DocumentReference", "44", False),
    )
    @ddt.unpack
    async def test_gather_real_docrefs_from_folder(self, resource_type, ident, add_unknown):
        with tempfile.NamedTemporaryFile() as file:
            ids = [ident, "unknown-doc"] if add_unknown else [ident]
            self.write_id_file(file.name, f"{resource_type.lower()}_id", ids)
            await self.run_upload_notes(docrefs=file.name)

        self.assertEqual({f"{resource_type}/{ident}"}, self.get_exported_refs())
        self.assertEqual({f"{resource_type}/{ident}"}, self.get_pushed_refs())

    async def test_gather_all_docrefs_from_folder(self):
        await self.run_upload_notes()
        self.assertEqual(
            {
                "DiagnosticReport/f201",
                "DiagnosticReport/ultrasound",
                "DocumentReference/43",
                "DocumentReference/44",
            },
            self.get_exported_refs(),
        )
        self.assertEqual(
            {
                "DiagnosticReport/f201",
                "DiagnosticReport/ultrasound",
                "DocumentReference/43",
                "DocumentReference/44",
            },
            self.get_pushed_refs(),
        )

    async def test_skip_no_attachment_docs(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
                writer.write(TestUploadNotes.make_docref("D1", content=[]))
                writer.write(TestUploadNotes.make_docref("D2"))
            await self.run_upload_notes(input_path=tmpdir, philter="disable")

        self.assertEqual({"DocumentReference/D2"}, self.get_pushed_refs())

    async def test_run_upload_notes_deids_log(self):
        pdf = {"attachment": {"contentType": "application/pdf", "data": "AA=="}}
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
                writer.write(TestUploadNotes.make_docref("unparsed-pdf-00111", content=[pdf]))
                writer.write(TestUploadNotes.make_docref("D2"))
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                await self.run_upload_notes(input_path=tmpdir, philter="disable")

        self.assertEqual({"DocumentReference/D2"}, self.get_pushed_refs())
        self.assertIn(
            "found unparsed data. Detected mimetype(s): application/pdf\n", stdout.getvalue()
        )
        self.assertNotIn("unparsed-pdf-00111", stdout.getvalue())

    async def test_successful_push_to_label_studio(self):
        await self.run_upload_notes()

        # Confirm we passed LS args down to the Label Studio client
        self.assertEqual(
            [mock.call("https://localhost/labelstudio", "abc123", 21)],
            self.ls_client_mock.call_args_list,
        )

        # Confirm we imported tasks formatted with NLP correctly
        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(["23", "25"], [t.encounter_id for t in tasks])
        self.assertEqual(
            [
                "71b6e68140b2b8dc76a313be69627739573510954ec677d3d503f549673cce97",
                "44fd65be3e9fee4557a6c12cb40ee0659137b9445a813f87d9950a97534ad353",
            ],
            [t.anon_encounter_id for t in tasks],
        )
        self.assertEqual(
            [
                {
                    "DiagnosticReport/ultrasound": "DiagnosticReport/edd7402c6fb62706e9c67b9f801171b3df597391d04b3afad71d827ec88dea45",
                    "DocumentReference/43": "DocumentReference/ee448bae9c010410080183e7914151097dd6b927dbd8a58efcf0859fc32907a6",
                },
                {
                    "DiagnosticReport/f201": "DiagnosticReport/ea57c2bd658d69775ef8a58a9233104ec340f5440b5453a8bbb3acff7f186afd",
                    "DocumentReference/44": "DocumentReference/7a1f76190039b872a3016843e1712048cef3787931c000f0ea66b15962ccf65d",
                },
            ],
            [t.doc_mappings for t in tasks],
        )
        self.assertEqual(
            [
                self.wrap_note(
                    "Abdominal Ultrasound",
                    "Notes for fever",
                    date="12/01/12 12:00:00",
                    dxreport=True,
                    people=[("Practitioner/example", ["Specialty: General medical practice"])],
                )
                + self.wrap_note("Admission MD", "Notes for fever", date="06/23/21", first=False),
                self.wrap_note(
                    "CT of head-neck",
                    "Notes! for fever",
                    date="12/01/12 12:00:00",
                    dxreport=True,
                    people=[("Organization/f203", [])],
                )
                + self.wrap_note("Admission MD", "Notes! for fever", date="06/24/21", first=False),
            ],
            [t.text for t in tasks],
        )

    @ddt.data(True, False)
    async def test_overwrite(self, overwrite):
        """Verify we pass down --overwrite correctly"""
        await self.run_upload_notes(overwrite=overwrite)
        self.assertEqual(overwrite, self.ls_client.push_tasks.call_args[1]["overwrite"])

    def get_pushed_charts(self) -> list:
        return self.ls_client.push_tasks.call_args[0][0]

    ## Tests on --count and --seed, which limit how many charts get uploaded
    async def test_count_caps_uploads(self):
        """--count limits how many charts get uploaded"""
        # Default encounter grouping turns the 4 notes into 2 charts.
        await self.run_upload_notes("--count=1", "--seed=1")
        self.assertEqual(1, len(self.get_pushed_charts()))

    async def test_count_is_reproducible_with_seed(self):
        """The same --count and --seed pick the same charts"""
        await self.run_upload_notes("--count=1", "--seed=1")
        first = self.get_pushed_refs()
        # Second run needs a fresh export dir (make_export_dir requires an empty target)
        await self.run_upload_notes("--count=1", "--seed=1", f"--export-to={self.make_tempdir()}")
        self.assertEqual(first, self.get_pushed_refs())

    async def test_count_larger_than_available(self):
        """--count larger than the chart count uploads everything, without error"""
        await self.run_upload_notes("--count=100", "--seed=1")
        self.assertEqual(2, len(self.get_pushed_charts()))
        self.assertEqual(4, len(self.get_pushed_refs()))

    async def test_count_is_applied_after_grouping(self):
        """--count counts final charts, not individual notes"""
        # 4 notes group into 2 encounter charts, so --count=2 keeps both charts (all 4 notes) --
        # proving the cap counts charts rather than notes.
        await self.run_upload_notes("--count=2", "--seed=1")
        self.assertEqual(2, len(self.get_pushed_charts()))
        self.assertEqual(4, len(self.get_pushed_refs()))

        # Without grouping, each note is its own chart, so --count=2 keeps only 2 notes.
        await self.run_upload_notes(
            "--count=2", "--seed=1", "--grouping=none", f"--export-to={self.make_tempdir()}"
        )
        self.assertEqual(2, len(self.get_pushed_charts()))
        self.assertEqual(2, len(self.get_pushed_refs()))

    @ddt.data("0", "-1")
    async def test_bad_count(self, count):
        """--count must be a positive number"""
        with self.assertRaises(SystemExit) as cm:
            await self.run_upload_notes(f"--count={count}")
        self.assertEqual(errors.ARGS_INVALID, cm.exception.code)

    async def test_count_without_export_to_warns(self):
        """--count with no --export-to warns that no manifest will be saved"""
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            await self.run_upload_notes("--count=1", "--seed=1", export_to=False)
        self.assertIn("Warning: --export-to is not set", stdout.getvalue())

    async def test_no_count_without_export_to_does_not_warn(self):
        """Without --count, no --export-to warning is printed"""
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            await self.run_upload_notes(export_to=False)
        self.assertNotIn("Warning: --export-to is not set", stdout.getvalue())

    async def test_manifest_written(self):
        """A manifest of uploaded notes is written into the export folder"""
        await self.run_upload_notes()

        with common.read_csv(cfs.FsPath(f"{self.export_path}/uploaded_notes.csv")) as reader:
            rows = list(reader)

        # One row per uploaded real note, matching what we pushed to Label Studio
        self.assertEqual(self.get_pushed_refs(), {row["note_ref"] for row in rows})

        # And the anonymized note ref round-trips through the codebook
        by_ref = {row["note_ref"]: row for row in rows}
        self.assertEqual(
            f"DocumentReference/{ANON_43}", by_ref["DocumentReference/43"]["anon_note_ref"]
        )

    @ddt.data(
        ({}, True),  # default args
        ({"philter": "redact"}, True),
        ({"philter": "disable"}, False),
        ({"no_philter": True}, False),
    )
    @ddt.unpack
    async def test_philter_redact(self, upload_args, expect_redacted):
        notes = [
            LabelStudioNote(
                "Unique",
                "Pat",
                "PatAnon",
                "EncID",
                "EncAnon",
                header="My Title",
                text="John Smith called on 10/13/2010",
            )
        ]
        with mock.patch("cumulus_etl.upload_notes.cli.read_notes_from_ndjson", return_value=notes):
            await self.run_upload_notes(**upload_args)

        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(1, len(tasks))
        task = tasks[0]

        if expect_redacted:
            expected_text = "**** ***** called on 10/13/2010"  # we don't philter dates
        else:
            expected_text = "John Smith called on 10/13/2010"
        self.assertIn(expected_text, task.text)

    async def test_philter_label(self):
        notes = [
            LabelStudioNote(
                "Unique",
                "Pat",
                "PatAnon",
                "EncID",
                "EncAnon",
                header="My Title",
                text="John Smith called on 10/13/2010",
            )
        ]
        with mock.patch("cumulus_etl.upload_notes.cli.read_notes_from_ndjson", return_value=notes):
            await self.run_upload_notes(philter="label")

        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(1, len(tasks))
        task = tasks[0]

        # Higher span numbers because we insert some header text
        self.assertEqual({11: 15, 16: 21}, task.philter_map)

    async def test_grouped_datetime(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/DocumentReference.ndjson")) as writer:
                writer.write(TestUploadNotes.make_docref("D1", enc_id="E1", text="DocRef 1"))
                writer.write(
                    TestUploadNotes.make_docref(
                        "D2", enc_id="E1", text="DocRef 2", date="2018-01-03T13:10:10+01:00"
                    )
                )
                writer.write(
                    TestUploadNotes.make_docref(
                        "D3",
                        enc_id="E1",
                        text="DocRef 3",
                        date="2018-01-03T13:10:20Z",
                        period_start="2018",
                    )
                )
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/DiagnosticReport.ndjson")) as writer:
                writer.write(
                    TestUploadNotes.make_dxreport(
                        "R1", enc_id="E1", text="DxRep 1", date="2018-01-03T13:10:50+01:00"
                    )
                )
                writer.write(
                    TestUploadNotes.make_dxreport(
                        "R2", enc_id="E1", text="DxRep 2", period_start="2018-01-03T13:10:51+01:00"
                    )
                )
            await self.run_upload_notes(input_path=tmpdir, philter="disable")

        notes = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(1, len(notes))
        note = notes[0]

        self.assertEqual(note.date.isoformat(), "2018-01-01T00:00:00")

        # The order will be oldest->newest (None placed last)
        self.assertEqual(
            self.wrap_note("unknown", "DocRef 3", date="01/01/18")
            + self.wrap_note("unknown", "DocRef 2", date="01/03/18 13:10:10", first=False)
            + self.wrap_note(
                "unknown", "DxRep 1", date="01/03/18 13:10:50", first=False, dxreport=True
            )
            + self.wrap_note(
                "unknown", "DxRep 2", date="01/03/18 13:10:51", first=False, dxreport=True
            )
            + self.wrap_note("unknown", "DocRef 1", first=False),
            note.text,
        )

    async def test_grouped_encounter_offsets(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/DocumentReference.ndjson")) as writer:
                writer.write(TestUploadNotes.make_docref("D1", enc_id="43"))
                writer.write(TestUploadNotes.make_docref("D2", enc_id="43"))
            await self.run_upload_notes(input_path=tmpdir)

        notes = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(1, len(notes))
        note = notes[0]

        # Did we mark that both IDs occur in one note correctly?
        self.assertEqual(
            {
                "DocumentReference/D1": f"DocumentReference/{ANON_D1}",
                "DocumentReference/D2": f"DocumentReference/{ANON_D2}",
            },
            note.doc_mappings,
        )

        # Did we mark the internal docref spans correctly?
        first_span = (146, 160)
        second_span = (309, 323)
        self.assertEqual(
            {"DocumentReference/D1": first_span, "DocumentReference/D2": second_span},
            note.doc_spans,
        )
        self.assertEqual("What's up doc?", note.text[first_span[0] : first_span[1]])
        self.assertEqual("What's up doc?", note.text[second_span[0] : second_span[1]])

    async def test_docrefs_without_encounters_are_included(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/DocumentReference.ndjson")) as writer:
                # One docref without any context/encounter info
                docref1 = self.make_docref("D1")
                del docref1["context"]
                writer.write(docref1)

                # And one with all the normal goodies
                writer.write(self.make_docref("D2"))

            await self.run_upload_notes(input_path=tmpdir)

        self.assertEqual({"DocumentReference/D1", "DocumentReference/D2"}, self.get_exported_refs())
        self.assertEqual({"DocumentReference/D1", "DocumentReference/D2"}, self.get_pushed_refs())

        # Confirm we pushed a self-reference up as the encounter ID
        notes = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual({n.unique_id for n in notes}, {"enc-D2", "DocumentReference/D1"})
        self.assertEqual({n.encounter_id for n in notes}, {"enc-D2", None})
        self.assertEqual(
            {n.anon_encounter_id for n in notes},
            {"1587db29c32f35546ba2f975034bcb9d8cc00871a06e235cb92533b2c3fa0f4b", None},
        )

    async def test_no_grouping(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/DocumentReference.ndjson")) as writer:
                writer.write(self.make_docref("D1", enc_id="Enc1", period_start="2021-01-01"))
                writer.write(self.make_docref("D2", enc_id="Enc1"))
                writer.write(self.make_docref("D3", enc_id="Enc1", period_start="2020-01-01"))
                writer.write(self.make_docref("D4", enc_id="Enc2", period_start="2019-01-01"))
            await self.run_upload_notes("--grouping=none", input_path=tmpdir)

        notes = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(
            [n.unique_id for n in notes],
            [  # Each note got separated by itself, ordered by encounter time
                "DocumentReference/D4",
                "DocumentReference/D3",
                "DocumentReference/D1",
                "DocumentReference/D2",
            ],
        )

    @mock.patch("cumulus_etl.cli_utils.is_url_available")
    async def test_label_studio_url_must_be_reachable(self, mock_url):
        """An upload run pings the server before doing any work"""
        # Start with error case for our URL check (against label studio)
        mock_url.return_value = False
        with self.assertRaises(SystemExit) as cm:
            await self.run_upload_notes(skip_init_checks=False)
        self.assertEqual(mock_url.call_count, 1)
        self.assertEqual(cm.exception.code, errors.LABEL_STUDIO_MISSING)

        # Let the URL pass and confirm we now run successfully
        mock_url.return_value = True
        await self.run_upload_notes(skip_init_checks=False)

    async def test_highlights(self):
        # Test both commas and multiple args. Add some highlights that are internal words which
        # won't get found. Use two identical texts in same encounter to test grouping too.
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
                text = "Report of nightmare on Elm St. But 'Freddy' isn't real. A+ Street."
                writer.write(TestUploadNotes.make_docref("D1", enc_id="E1", text=text))
                writer.write(TestUploadNotes.make_docref("D2", enc_id="E1", text=text))
            await self.run_upload_notes(
                "--highlight-by-word=Elm",
                "--highlight=st,FREDDY,a+",
                "--highlight-by-regex=st...t",
                input_path=tmpdir,
                philter="disable",
            )

        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(len(tasks), 1)
        self.assertEqual(
            [
                tasks[0].text[highlight.span[0] : highlight.span[1]]
                for highlight in tasks[0].highlights
            ],
            ["Elm", "St", "Freddy", "A+", "Street", "Elm", "St", "Freddy", "A+", "Street"],
        )
        self.assertEqual(
            [highlight.span for highlight in tasks[0].highlights],
            [
                (169, 172),
                (173, 175),
                (182, 188),
                (202, 204),
                (205, 211),
                (384, 387),
                (388, 390),
                (397, 403),
                (417, 419),
                (420, 426),
            ],
        )
        self.assertEqual({highlight.origin for highlight in tasks[0].highlights}, {"Cumulus"})
        self.assertEqual({highlight.label for highlight in tasks[0].highlights}, {"Tag"})
        self.assertEqual({highlight.sublabel_name for highlight in tasks[0].highlights}, {None})

    async def test_highlight_boundaries(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
                text = ".A+/x.A+,.A+x..A+.*.A+"  # 1st, 4th, and 5th ".A+" will match
                writer.write(TestUploadNotes.make_docref("D1", enc_id="E1", text=text))
            await self.run_upload_notes("--highlight=.a+", input_path=tmpdir, philter="disable")

        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(len(tasks), 1)
        self.assertEqual(len(tasks[0].highlights), 3)
        self.assertEqual(
            [highlight.span for highlight in tasks[0].highlights],
            [(146, 149), (160, 163), (165, 168)],
        )

    async def test_label_by_csv(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
                writer.write(TestUploadNotes.make_docref("D1", enc_id="E1", text="one two"))
                writer.write(TestUploadNotes.make_docref("D2", enc_id="E2", text="three"))
            csv_file = f"{tmpdir}/labels.csv"
            with open(csv_file, "w", newline="", encoding="utf8") as f:
                f.write("documentreference_id,label,span,origin\n")
                f.write("D1,number,0:3,test_study__nlp_me\n")
                f.write("D1,number,4:7,test_study__nlp_you\n")
                f.write("D2,number,0:5,test_study__nlp_you\n")
                f.write("D1,single,0:3,test_study__nlp_you\n")
            await self.run_upload_notes(
                f"--label-by-csv={csv_file}", input_path=tmpdir, philter="disable"
            )

        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(len(tasks), 2)
        self.assertEqual(
            tasks[0].highlights,
            [
                Highlight("number", (146, 149), "me"),
                Highlight("number", (150, 153), "you"),
                Highlight("single", (146, 149), "you"),
            ],
        )
        self.assertEqual(tasks[1].highlights, [Highlight("number", (146, 151), "you")])

    async def test_export_labels_to(self):
        """Labels parsed out of an NLP table come back out as Chart Review annotator files"""
        labels_path = os.path.join(self.export_path, "labels")
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
                writer.write(TestUploadNotes.make_docref("D1", enc_id="E1", text="one two"))
                writer.write(TestUploadNotes.make_docref("D2", enc_id="E2", text="three"))
            csv_file = f"{tmpdir}/labels.csv"
            with open(csv_file, "w", newline="", encoding="utf8") as f:
                f.write("documentreference_id,label,span,origin\n")
                f.write("D1,number,0:3,test_study__nlp_me\n")
                f.write("D1,number,4:7,test_study__nlp_you\n")
                f.write("D2,number,0:5,test_study__nlp_you\n")
                f.write("D1,single,0:3,test_study__nlp_you\n")
            await self.run_upload_notes(
                f"--label-by-csv={csv_file}",
                f"--export-labels-to={labels_path}",
                input_path=tmpdir,
                philter="disable",
            )

        def read(filename: str) -> list[dict]:
            with common.read_csv(cfs.FsPath(os.path.join(labels_path, filename))) as reader:
                return list(reader)

        # Each origin is its own annotator file, and each file covers every uploaded note -
        # "me" said nothing about D2, which is a blank label rather than a missing row.
        self.assertEqual(
            [
                {"note_ref": "DocumentReference/D1", "label": "number"},
                {"note_ref": "DocumentReference/D2", "label": ""},
            ],
            read("labels-me.csv"),
        )
        self.assertEqual(
            [
                {"note_ref": "DocumentReference/D1", "label": "number"},
                {"note_ref": "DocumentReference/D1", "label": "single"},
                {"note_ref": "DocumentReference/D2", "label": "number"},
            ],
            read("labels-you.csv"),
        )

    async def test_no_upload(self):
        """--no-upload writes the local files but never touches Label Studio"""
        labels_path = os.path.join(self.export_path, "labels")
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
                writer.write(TestUploadNotes.make_docref("D1", enc_id="E1", text="one two"))
            csv_file = f"{tmpdir}/labels.csv"
            with open(csv_file, "w", newline="", encoding="utf8") as f:
                f.write("documentreference_id,label,span\n")
                f.write("D1,number,0:3\n")
            # Note the missing LS_URL positional, and no --ls-token / --ls-project.
            await cli.main(
                [
                    "upload-notes",
                    tmpdir,
                    self.phi_path,
                    "--no-upload",
                    "--philter=disable",
                    f"--label-by-csv={csv_file}",
                    f"--export-labels-to={labels_path}",
                ]
            )

        self.assertFalse(self.ls_client.push_tasks.called)
        self.assertFalse(self.ls_client_mock.called)  # we never even built a client
        with common.read_csv(cfs.FsPath(f"{labels_path}/labels-cumulus.csv")) as reader:
            self.assertEqual(
                [{"note_ref": "DocumentReference/D1", "label": "number"}], list(reader)
            )

    async def test_no_upload_skips_url_check(self):
        """A --no-upload run shouldn't ping a Label Studio server that may not exist"""
        with mock.patch("cumulus_etl.cli_utils.is_url_available") as mock_url:
            await self.run_upload_notes("--no-upload", skip_init_checks=False)
        self.assertEqual(mock_url.call_count, 0)

    async def test_no_upload_without_an_output_errors(self):
        """--no-upload with nowhere to write anything would be a no-op"""
        with self.assertRaises(SystemExit) as cm:
            await self.run_upload_notes("--no-upload", export_to=False)
        self.assertEqual(errors.ARGS_INVALID, cm.exception.code)

    @ddt.data(
        ["--ls-project=21"],  # no token
        ["--ls-token=TOKEN"],  # no project
        [],  # neither
    )
    async def test_missing_label_studio_args_error(self, ls_args):
        """Without --no-upload, the Label Studio arguments are still required"""
        # Note that --skip-init-checks is passed below: that flag turns off the *server* ping,
        # and must not take the argument checks down with it.
        ls_args = [x.replace("TOKEN", self.token_path) for x in ls_args]
        with self.assertRaises(SystemExit) as cm:
            await cli.main(
                [
                    "upload-notes",
                    self.input_path,
                    self.phi_path,
                    "--label-studio-url=https://localhost/labelstudio",
                    "--skip-init-checks",
                    *ls_args,
                ]
            )
        self.assertEqual(errors.ARGS_INVALID, cm.exception.code)

    @mock.patch("cumulus_etl.cli_utils.is_url_available")
    async def test_missing_url_errors_before_pinging_it(self, mock_url):
        """Argument checks run before the server ping, so a missing URL isn't reported as 'None'"""
        # Note the lack of --skip-init-checks: we want the server ping to be on the table, and to
        # confirm we bail out with a useful message before ever reaching it.
        with self.assertRaises(SystemExit) as cm:
            await cli.main(
                [
                    "upload-notes",
                    self.input_path,
                    self.phi_path,
                    "--ls-project=21",
                    f"--ls-token={self.token_path}",
                ]
            )
        self.assertEqual(errors.ARGS_INVALID, cm.exception.code)
        self.assertEqual(mock_url.call_count, 0)

    async def test_label_by_anon_csv(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/dxreport.ndjson")) as writer:
                writer.write(TestUploadNotes.make_dxreport("D2", enc_id="E2"))
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
                writer.write(TestUploadNotes.make_docref("D1", enc_id="E1"))
            csv_file = f"{tmpdir}/labels.csv"
            with open(csv_file, "w", newline="", encoding="utf8") as f:
                f.write("note_ref,label,span,origin,sublabel_name,sublabel_value\n")
                f.write(f"DocumentReference/{ANON_D1},test,0:3,custom,,,\n")
                f.write(f"DiagnosticReport/{ANON_D2},test,4:7,,My Choice,My Value\n")
            await self.run_upload_notes(
                f"--label-by-anon-csv={csv_file}", input_path=tmpdir, philter="disable"
            )

        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(len(tasks), 2)
        self.assertEqual(
            tasks[0].highlights,
            [
                Highlight(
                    "test",
                    (162, 165),
                    "Cumulus",
                    sublabel_name="My Choice",
                    sublabel_value="My Value",
                )
            ],
        )
        self.assertEqual(tasks[1].highlights, [Highlight("test", (146, 149), "custom")])

    async def test_no_labels_matched_warns(self):
        """A label source that matches nothing should say so, not just quietly do nothing"""
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
                writer.write(TestUploadNotes.make_docref("D1", enc_id="E1", text="one two"))
            csv_file = f"{tmpdir}/labels.csv"
            with open(csv_file, "w", newline="", encoding="utf8") as f:
                f.write("documentreference_id,label,span\n")
                f.write("NOPE,number,0:3\n")
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                await self.run_upload_notes(
                    f"--label-by-csv={csv_file}", input_path=tmpdir, philter="disable"
                )

        self.assertIn("no labels matched any of the notes", stdout.getvalue())

    async def test_label_by_athena_table(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/dxreport.ndjson")) as writer:
                writer.write(TestUploadNotes.make_dxreport("D1"))

            self.mock_athena(["patient_id,label,span", f"{ANON_P1},my-label,0:5"])
            await self.run_upload_notes(
                "--label-by-athena-table=db.cohort__test", input_path=tmpdir, philter="disable"
            )

        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0].highlights, [Highlight("my-label", (158, 163), "Cumulus")])

    async def test_label_by_multiple(self):
        with self.assert_fatal_exit(errors.MULTIPLE_LABELING_ARGS):
            await self.run_upload_notes(
                "--label-by-athena-table=db.cohort__test",
                "--label-by-csv=hello.txt",
            )

    async def test_sorting(self):
        tmpdir = self.make_tempdir()

        with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docs.ndjson")) as writer:
            writer.write(
                TestUploadNotes.make_docref(
                    "D4",
                    enc_id="E1",
                    patient_id="P1",
                    date="2000-01-04",
                )
            )
            writer.write(
                TestUploadNotes.make_docref(
                    "D3",
                    enc_id="E2",
                    patient_id="P2",
                    date="2000-01-03",
                )
            )
            writer.write(
                TestUploadNotes.make_docref(
                    "D2",
                    enc_id="E3",
                    patient_id="P1",
                    date="2000-01-02",
                )
            )
            writer.write(
                TestUploadNotes.make_docref(
                    "D1",
                    enc_id="E2",
                    patient_id="P2",
                    date="2000-01-01",
                )
            )
        await self.run_upload_notes(input_path=tmpdir, philter="disable")
        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(
            [list(task.doc_mappings.keys()) for task in tasks],
            # Earliest patient first, then earliest encounters, then earliest docs
            [
                ["DocumentReference/D1", "DocumentReference/D3"],
                ["DocumentReference/D2"],
                ["DocumentReference/D4"],
            ],
        )

    async def test_authors_in_header(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/dxreport.ndjson")) as writer:
                writer.write(
                    TestUploadNotes.make_dxreport(
                        "D1", authors=["Practitioner/pA", "Organization/oA"]
                    )
                )
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/docref.ndjson")) as writer:
                writer.write(
                    TestUploadNotes.make_docref(
                        "D1", authors=["PractitionerRole/rA", "PractitionerRole/rB"]
                    )
                )
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/people.ndjson")) as writer:
                writer.write(
                    {
                        "resourceType": "Practitioner",
                        "id": "pA",
                        "name": [{"text": "A. Last"}],
                    }
                )
                writer.write(
                    {
                        "resourceType": "Practitioner",
                        "id": "pB",
                        "name": [{"text": "B. Last"}],
                    }
                )
            with common.NdjsonWriter(cfs.FsPath(f"{tmpdir}/roles.ndjson")) as writer:
                writer.write(
                    {
                        "resourceType": "PractitionerRole",
                        "id": "rA",
                        "practitioner": {"reference": "Practitioner/pA"},
                        "code": [
                            {"coding": [{"display": "A.Role1a"}, {"display": "A.Role1b"}]},
                            {"text": "A.Role2"},
                        ],
                    }
                )
                writer.write(
                    {
                        "resourceType": "PractitionerRole",
                        "id": "rA.2",
                        "practitioner": {"reference": "Practitioner/pA"},
                        "specialty": [{"text": "A.Spec1"}],
                    }
                )
                writer.write(
                    {
                        "resourceType": "PractitionerRole",
                        "id": "rB",
                        "practitioner": {"reference": "Practitioner/pB"},
                        "code": [{"text": "B.Role1"}],
                        "specialty": [{"text": "B.Spec1"}],
                    }
                )

            await self.run_upload_notes(input_path=tmpdir, philter="disable")

        tasks = self.ls_client.push_tasks.call_args[0][0]
        self.assertEqual(
            [
                self.wrap_note(
                    "unknown",
                    "What's up doc?",
                    date="unknown",
                    dxreport=True,
                    people=[
                        ("A. Last", ["Role: A.Role1a", "Role: A.Role2", "Specialty: A.Spec1"]),
                        ("Organization/oA", []),
                    ],
                )
                + self.wrap_note(
                    "unknown",
                    "What's up doc?",
                    date="unknown",
                    first=False,
                    people=[
                        ("A. Last", ["Role: A.Role1a", "Role: A.Role2"]),  # no A.Spec1
                        ("B. Last", ["Role: B.Role1", "Specialty: B.Spec1"]),
                    ],
                ),
            ],
            [t.text for t in tasks],
        )
