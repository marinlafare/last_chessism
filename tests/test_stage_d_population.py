"""Population admission and budget guards; no database or Docker access."""
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts import stage_d_populate as population


class PopulationSafetyTests(unittest.TestCase):
    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='chessism-canonical-population-')
        self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name)
        for name in ('source','target','verification','evidence'):(self.root/name).mkdir()
        (self.root/'source/pgdata').mkdir()
        (self.root/'source/.stage-d-owner').write_text('chessism-stage-d-20261119')
        (self.root/'target/.stage-d-owner').write_text(population.TARGET_OWNER)
        ready={'read_only':True,'tables_verified':197,
               'archive_sha256':'d4a050c44cb0bae20a5906c4b776fd706878cc57614bf60f752d657e6b18420b'}
        for name,value in [('source-ready',ready),('restore-status',{'status':'finished','exit_code':0}),
                           ('restored-counts',[{'rows':1,'restored_rows':1}]*197)]:
            (self.root/'verification'/f'{name}.json').write_text(json.dumps(value))
        for name,value in [('SOURCE',self.root/'source/pgdata'),('TARGET',self.root/'target/pgdata'),
                           ('VERIFICATION',self.root/'verification'),('EVIDENCE',self.root/'evidence')]:
            p=patch.object(population,name,value);p.start();self.addCleanup(p.stop)
        p=patch.object(population.os,'geteuid',return_value=999);p.start();self.addCleanup(p.stop)
        self.control=patch.object(population.subprocess,'check_output',return_value=
            'Database system identifier: '+population.SOURCE_ID+'\nDatabase cluster state: shut down\n')
        self.check_control=self.control.start();self.addCleanup(self.control.stop)

    def test_exact_verified_stopped_source_and_fresh_owned_target_are_admitted(self):
        population.validate_resources()

    def test_foreign_volume_markers_are_rejected(self):
        for name in ('source','target'):
            marker=self.root/name/'.stage-d-owner';old=marker.read_text();marker.write_text('foreign')
            with self.subTest(name=name),self.assertRaisesRegex(ValueError,'ownership mismatch'):
                population.validate_resources()
            marker.write_text(old)

    def test_existing_target_and_active_source_are_never_taken_over(self):
        population.TARGET.mkdir()
        with self.assertRaisesRegex(ValueError,'overwrite/takeover'):
            population.validate_resources()
        population.TARGET.rmdir()
        (population.SOURCE/'postmaster.pid').write_text('123')
        with self.assertRaisesRegex(ValueError,'overwrite/takeover'):
            population.validate_resources()

    def test_wrong_cluster_identity_or_unclean_shutdown_is_rejected(self):
        for value in ['Database system identifier: other\nDatabase cluster state: shut down\n',
                      'Database system identifier: '+population.SOURCE_ID+'\nDatabase cluster state: in production\n']:
            self.check_control.return_value=value
            with self.assertRaisesRegex(ValueError,'identity or clean shutdown'):
                population.validate_resources()

    def test_missing_count_verification_is_not_treated_as_success(self):
        (population.VERIFICATION/'restored-counts.json').write_text('[]')
        with self.assertRaisesRegex(ValueError,'verification is incomplete'):
            population.validate_resources()

    def test_budget_and_stop_sentinel_fail_before_further_writes(self):
        job=population.Population()
        with patch.object(population.shutil,'disk_usage',return_value=SimpleNamespace(free=300*population.GIB)):
            job.target_bytes=population.MAX_TARGET_BYTES+1
            with self.assertRaisesRegex(RuntimeError,'size budget'):job.check_budget()
            job.target_bytes=0
            (population.EVIDENCE/'STOP_POPULATION').touch()
            with self.assertRaisesRegex(RuntimeError,'stop requested'):job.check_budget()
        (population.EVIDENCE/'STOP_POPULATION').unlink()
        with patch.object(population.shutil,'disk_usage',return_value=SimpleNamespace(free=79*population.GIB)):
            with self.assertRaisesRegex(RuntimeError,'free-space'):job.check_budget()

    def test_elapsed_time_does_not_stop_user_authorized_unlimited_run(self):
        job=population.Population()
        job.clock-=10*365*24*60*60
        with patch.object(population.shutil,'disk_usage',return_value=SimpleNamespace(free=300*population.GIB)):
            job.check_budget()
        self.assertIsNone(job.status['budget']['seconds'])
