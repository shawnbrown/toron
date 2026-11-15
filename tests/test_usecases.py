"""A handful of integration tests to check for idiomatic use cases
that we want make sure are as convinient as possible for users.
"""

import argparse
import logging
import os
import shutil
import sys
import tempfile
import unittest
from io import StringIO

try:
    import pandas as pd
except ImportError:
    pd = None

from .common import DummyRedirection, IncrementalTestingMixin
from toron.space import DataSpace
from toron.graph import load_mapping
from toron import cli, bind_file
from toron.cli.main import main
from toron.cli.common import ExitCode


class TestBuildUsingAPI(unittest.TestCase):
    def setUp(self):
        self.maxDiff = None

        self.node1 = DataSpace()
        self.node1.add_index_columns('idx1', 'idx2', 'idx3')
        self.node1.add_partition_definitions({'idx1'}, {'idx1', 'idx2'})
        self.node1.add_weight_group('wght', make_default=True)
        self.node1.insert_index([
            ['idx1', 'idx2', 'idx3', 'wght'],
            ['A', 'z', 'a', 72],
            ['B', 'x', 'b', 37.5],
            ['B', 'y', 'c', 62.5],
            ['C', 'x', 'd', 75],
            ['C', 'y', 'e', 25],
            ['D', 'x', 'f', 25],
            ['D', 'x', 'g', 0],
            ['D', 'y', 'h', 50],
            ['D', 'y', 'i', 25],
        ])
        self.node1.insert_quantities(
            value='value',
            attributes='variable',
            data=[
                ['idx1', 'idx2', 'idx3', 'variable', 'value'],
                ['A', 'z', 'a', 'foo', 100],
                ['B', 'x', 'b', 'foo', 100],
                ['B', 'y', 'c', 'bar', 100],
                ['C', 'x', 'd', 'bar', 100],
                ['C', 'y', 'e', 'bar', 100],
                ['D', 'x', 'f', 'bar', 100],
                ['D', 'x', 'g', 'baz', 100],
                ['D', 'y', 'h', 'baz', 100],
                ['D', 'y', 'i', 'baz', 100],
            ],
        )

        self.node2 = DataSpace()
        self.node2.add_index_columns('idx1', 'idx2')
        self.node2.add_partition_definitions({'idx1'})
        self.node2.add_weight_group('wght', make_default=True)
        self.node2.insert_index([
            ['idx1', 'idx2', 'wght'],
            ['A', 'Athens', 25],
            ['A', 'Boston', 75],
            ['B', 'Charleston', 80],
            ['C', 'Dover', 25],
            ['C', 'Erie', 75],
            ['D', 'Fayetteville', 37.5],
            ['D', 'Greensboro', 43.75],
            ['D', 'Hartford', 31.25],
            ['D', 'Irvine', 31.25],

        ])

        # Set up stream object to capture log messages.
        self.log_stream = StringIO()
        self.addCleanup(self.log_stream.close)

        # Add handler to 'app-toron' logger.
        applogger = logging.getLogger('app-toron')
        handler = logging.StreamHandler(self.log_stream)
        handler.setFormatter(logging.Formatter('%(levelname)s: %(message)s'))
        applogger.addHandler(handler)
        self.addCleanup(applogger.removeHandler, handler)

        # Add an exact mapping between node1 and node2.
        load_mapping(
            left_space=self.node1,
            direction='->',
            right_space=self.node2,
            link_name='population',
            data=[
                ['idx1', 'idx2', 'idx3', 'population', 'idx1', 'idx2'],
                ['A', 'z', 'a',  25, 'A', 'Athens'],
                ['A', 'z', 'a',  25, 'A', 'Boston'],
                ['B', 'x', 'b',  50, 'B', 'Charleston'],
                ['B', 'y', 'c',  50, 'B', 'Charleston'],
                ['C', 'x', 'd',  55, 'C', 'Dover'],
                ['C', 'y', 'e',  50, 'C', 'Erie'],
                ['D', 'x', 'f', 100, 'D', 'Fayetteville'],
                ['D', 'x', 'g', 100, 'D', 'Greensboro'],
                ['D', 'y', 'h', 100, 'D', 'Hartford'],
                ['D', 'y', 'i', 100, 'D', 'Irvine'],
            ],
        )

    def test_multiple_disagg(self):
        """Should be able to iterate over multiple disaggregations concurrently."""
        result_iter1 = self.node1('[variable="foo"]')
        result_iter2 = self.node1('[variable="bar"]')

        # Iterate over multiple disaggregations at the same time.
        self.assertEqual(next(result_iter1), ('A', 'z', 'a', 'foo', 100.0))
        self.assertEqual(next(result_iter2), ('B', 'y', 'c', 'bar', 100.0))
        self.assertEqual(next(result_iter1), ('B', 'x', 'b', 'foo', 100.0))
        self.assertEqual(next(result_iter2), ('C', 'x', 'd', 'bar', 100.0))
        self.assertEqual(next(result_iter2), ('C', 'y', 'e', 'bar', 100.0))
        self.assertEqual(next(result_iter2), ('D', 'x', 'f', 'bar', 100.0))
        with self.assertRaises(StopIteration):
            next(result_iter1)
        with self.assertRaises(StopIteration):
            next(result_iter2)

    def test_disagg_trans(self):
        result_iter = self.node1('[variable="foo"]') >> self.node2

        self.assertEqual(
            result_iter.columns,
            ['idx1', 'idx2', 'variable', 'value'],
        )
        self.assertEqual(
            set(result_iter),
            {('A', 'Athens', 'foo', 50.0),
             ('A', 'Boston', 'foo', 50.0),
             ('B', 'Charleston', 'foo', 100.0)},
        )

    def test_disagg_trans_negative_quantities(self):
        """Test disaggregation including negative quantities."""
        self.node1.insert_quantities(
            value='value',
            attributes='variable',
            data=[
                ['idx1', 'idx2', 'idx3', 'variable', 'value'],
                ['A', 'z', 'a', 'qux', -8.0],
                ['B', 'x', 'b', 'qux', +3.0],
                ['B', 'y', 'c', 'qux', -8.0],
            ],
        )

        result_iter = self.node1('[variable="foo"]', '[variable="qux"]') >> self.node2

        self.assertEqual(
            result_iter.columns,
            ['idx1', 'idx2', 'variable', 'value'],
        )
        self.assertEqual(
            set(result_iter),
            {('A', 'Athens',     'foo',  50.0),
             ('A', 'Boston',     'foo',  50.0),
             ('B', 'Charleston', 'foo', 100.0),
             ('A', 'Athens',     'qux',  -4.0),   # <- Half of source (-8.0).
             ('A', 'Boston',     'qux',  -4.0),   # <- Half of source (-8.0).
             ('B', 'Charleston', 'qux',  -5.0)},  # <- Combined sources (-8.0 and +3.0).
        )

    @unittest.skipUnless(pd, 'requires pandas')
    def test_disagg_trans_pandas(self):
        # Disaggregate, translate, and convert to DataFrame.
        df = (self.node1('[variable="foo"]') >> self.node2).to_pandas()

        expected_df = pd.DataFrame({
            'idx1': pd.Series(['A', 'A', 'B'], dtype='string'),
            'idx2': pd.Series(['Athens', 'Boston', 'Charleston'], dtype='string'),
            'variable': pd.Series(['foo', 'foo', 'foo'], dtype='string'),
            'value': pd.Series([50.0, 50.0, 100.0], dtype='float64'),
        })
        pd.testing.assert_frame_equal(df, expected_df)

        # Disaggregate, translate, convert to DataFrame, and set the index.
        df = (self.node1('[variable="foo"]') >> self.node2).to_pandas(index=True)

        expected_df = pd.DataFrame({
            'idx1': pd.Series(['A', 'A', 'B'], dtype='string'),
            'idx2': pd.Series(['Athens', 'Boston', 'Charleston'], dtype='string'),
            'variable': pd.Series(['foo', 'foo', 'foo'], dtype='string'),
            'value': pd.Series([50.0, 50.0, 100.0], dtype='float64'),
        })
        expected_df = expected_df.set_index(['idx1', 'idx2'])
        pd.testing.assert_frame_equal(df, expected_df)

    @unittest.skipUnless(pd, 'requires pandas')
    def test_disagg_trans_pandas_pivot(self):
        # Disaggregate, translate, convert to DataFrame, and pivot.
        data = self.node1() >> self.node2
        df_pivoted = data.to_pandas().pivot_table(
            index=data.index_columns,
            columns=('variable',),
            values='value',
        )

        # Create the expected DataFrame.
        df_expected = pd.DataFrame(
            data=[
                [float('nan'), float('nan'), 50.0],
                [float('nan'), float('nan'), 50.0],
                [100.0,        float('nan'), 100.0],
                [100.0,        float('nan'), float('nan')],
                [100.0,        float('nan'), float('nan')],
                [100.0,        float('nan'), float('nan')],
                [float('nan'), 100.0,        float('nan')],
                [float('nan'), 100.0,        float('nan')],
                [float('nan'), 100.0,        float('nan')],
            ],
            index=pd.MultiIndex.from_arrays([
                pd.Series(
                    data=['A', 'A', 'B', 'C', 'C', 'D', 'D', 'D', 'D'],
                    dtype='string',
                    name='idx1',
                ),
                pd.Series(
                    data=['Athens', 'Boston', 'Charleston', 'Dover', 'Erie',
                          'Fayetteville', 'Greensboro', 'Hartford', 'Irvine'],
                    dtype='string',
                    name='idx2',
                ),
            ]),
            columns=pd.Index(pd.Series(
                data=['bar', 'baz', 'foo'], dtype='string', name='variable'
            )),
            dtype='float64',
        )

        pd.testing.assert_frame_equal(df_pivoted, df_expected)


class TestBuildUsingOldCLI(unittest.TestCase):
    @staticmethod
    def unsafe_set_unique_id(node, unique_id):
        """Helper function to set unique_id values for testing."""
        node._connector._unique_id = unique_id
        with node._managed_transaction() as cur:
            property_repo = node._dal.PropertyRepository(cur)
            property_repo.add_or_update('unique_id', unique_id)

    def setUp(self):
        self.maxDiff = None

        if sys.version_info[:2] >= (3, 12):
            tmpdir = tempfile.TemporaryDirectory(prefix='toron-', delete=False)
            self.addClassCleanup(tmpdir.cleanup)
            dirpath = os.path.realpath(tmpdir.name)
        else:
            # TODO: Remove when dropping support for Python 3.11.
            dirpath = os.path.realpath(tempfile.mkdtemp(prefix='toron-'))
            self.addClassCleanup(shutil.rmtree, dirpath)

        self.filepath1 = os.path.join(dirpath, 'node1.toron')
        self.filepath2 = os.path.join(dirpath, 'node2.toron')

        node1 = DataSpace()
        self.unsafe_set_unique_id(node1, '11111111-1111-1111-1111-111111111111')
        node1.to_file(self.filepath1)
        cli.command_label.add(argparse.Namespace(
            filepath=self.filepath1,
            command='label',
            subcommand='add',
            names=['idx1,idx2,idx3'],
        ))
        cli.command_weight.add(argparse.Namespace(
            filepath=self.filepath1,
            command='weight',
            subcommand='add',
            name='wght',
            description=None,
            selectors=None,
            make_default=True,
        ))
        cli.command_index.import_records(argparse.Namespace(
            filepath=self.filepath1,
            command='index',
            subcommand='import',
            source='-',
            on_label_conflict='abort',
            on_weight_conflict='abort',
            stdin=DummyRedirection(
                'idx1,idx2,idx3,wght\n'
                'A,z,a,72\n'
                'B,x,b,37.5\n'
                'B,y,c,62.5\n'
                'C,x,d,75\n'
                'C,y,e,25\n'
                'D,x,f,25\n'
                'D,x,g,0\n'
                'D,y,h,50\n'
                'D,y,i,25\n'
            ),
        ))
        cli.command_attribute.add(argparse.Namespace(
            filepath=self.filepath1,
            command='attribute',
            subcommand='add',
            names=['variable'],
        ))
        cli.command_quantity.import_records(argparse.Namespace(
            filepath=self.filepath1,
            command='quantity',
            subcommand='import',
            source='-',
            value_column='quantity',
            ignore_missing_column=None,
            allow_invalid_label='abort',
            allow_invalid_partition='abort',
            on_existing='abort',
            stdin=DummyRedirection(
                'idx1,idx2,idx3,variable,quantity\n'
                '-,-,-,foo,5\n'
                'A,z,a,foo,100\n'
                'B,x,b,foo,100\n'
                'B,y,c,bar,100\n'
                'C,x,d,bar,100\n'
                'C,y,e,bar,100\n'
                'D,x,f,bar,100\n'
                'D,x,g,baz,100\n'
                'D,y,h,baz,100\n'
                'D,y,i,baz,100\n'
            ),
        ))

        node2 = DataSpace()
        self.unsafe_set_unique_id(node2, '22222222-2222-2222-2222-222222222222')
        node2.to_file(self.filepath2)
        cli.command_label.add(argparse.Namespace(
            filepath=self.filepath2,
            command='label',
            subcommand='add',
            names=['idx1', 'idx2']
        ))
        cli.command_weight.add(argparse.Namespace(
            filepath=self.filepath2,
            command='weight',
            subcommand='add',
            name='wght',
            description=None,
            selectors=None,
            make_default=True,
        ))
        cli.command_index.import_records(argparse.Namespace(
            filepath=self.filepath2,
            command='index',
            subcommand='import',
            source='-',
            on_label_conflict='abort',
            on_weight_conflict='abort',
            stdin=DummyRedirection(
                'idx1,idx2,wght\n'
                'A,Athens,25\n'
                'A,Boston,75\n'
                'B,Charleston,80\n'
                'C,Dover,25\n'
                'C,Erie,75\n'
                'D,Fayetteville,37.5\n'
                'D,Greensboro,43.75\n'
                'D,Hartford,31.25\n'
                'D,Irvine,31.25\n'
            ),
        ))

        cli.command_relation.add_link(argparse.Namespace(
            filepath=self.filepath1,
            command=':',
            filepath2=self.filepath2,
            subcommand='add',
            link_name='population',
            direction='both',
            description=None,
            selectors=None,
            make_default=True,
        ))

        csv_path = os.path.join(dirpath, 'mapping.csv')
        with open(csv_path, 'w') as f:
            f.write(
                'index_code,population,index_code\n'
                '0X27B3B62D,0.0,0X7054347B\n'
                '1XA0157D6E,25.0,1XF7F2FF38\n'
                '1XA0157D6E,25.0,2XA468A4BC\n'
                '2XF38F26EA,50.0,3X23CE6FFF\n'
                '3X7429EDA9,50.0,3X23CE6FFF\n'
                '4X54BB91E2,55.0,4X035C13B4\n'
                '5XD31D5AA1,45.0,5X84FAD8F7\n'
                '0X27B3B62D,5.0,5X84FAD8F7\n'
                '6X80870125,100.0,6XD7608373\n'
                '7X0721CA66,90.0,7X50C64830\n'
                '7X0721CA66,10.0,0X7054347B\n'
                '8XC1A3F9B3,100.0,8X96447BE5\n'
                '9X460532F0,100.0,9X11E2B0A6\n'
            )
            f.seek(0)  # Move pointer to beginning of file.

            cli.command_relation.import_records(argparse.Namespace(
                filepath=self.filepath1,
                command=':',
                filepath2=self.filepath2,
                subcommand='import',
                link_name=None,
                source=csv_path,
                direction='both',
                match_limit=1,
                allow_overlapping=False,
                allow_incomplete=False,
            ))

    def test_disaggregate_translate(self):
        node1 = bind_file(self.filepath1, mode='ro')
        node2 = bind_file(self.filepath2, mode='ro')

        result_iter = node1() >> node2  # <- Disaggregate and translate.

        self.assertEqual(
            result_iter.columns,
            ['idx1', 'idx2', 'variable', 'value'],
        )
        self.assertEqual(
            set(result_iter),
            {('-', '-',            'foo',   5.0),
             ('-', '-',            'baz',  10.0),
             ('A', 'Athens',       'foo',  50.0),
             ('A', 'Boston',       'foo',  50.0),
             ('B', 'Charleston',   'foo', 100.0),
             ('B', 'Charleston',   'bar', 100.0),
             ('C', 'Dover',        'bar', 100.0),
             ('C', 'Erie',         'bar', 100.0),
             ('D', 'Fayetteville', 'bar', 100.0),
             ('D', 'Greensboro',   'baz',  90.0),
             ('D', 'Hartford',     'baz', 100.0),
             ('D', 'Irvine',       'baz', 100.0)},
        )


class TestBuildUsingCLI(IncrementalTestingMixin, unittest.TestCase):
    """Tests the incremental creation, update, and linking of
    `DataSpace` files using the `IncrementalTestingMixin`.
    """
    @staticmethod
    def unsafe_set_unique_id(ds, unique_id):
        """Helper function to set unique_id values for testing."""
        ds._connector._unique_id = unique_id
        with ds._managed_transaction() as cur:
            property_repo = ds._dal.PropertyRepository(cur)
            property_repo.add_or_update('unique_id', unique_id)

    @classmethod
    def setUpClass(cls):
        """Initialize `step_failed` and temporary directory."""
        super().setUpClass()

        if sys.version_info[:2] >= (3, 12):
            tmpdir = tempfile.TemporaryDirectory(prefix='toron-', delete=False)
            cls.addClassCleanup(tmpdir.cleanup)
            cls.dirpath = os.path.realpath(tmpdir.name)
        else:
            # TODO: Remove when dropping support for Python 3.11.
            cls.dirpath = os.path.realpath(tempfile.mkdtemp(prefix='toron-'))
            cls.addClassCleanup(shutil.rmtree, cls.dirpath)

        cls.filepath1 = os.path.join(cls.dirpath, 'file1.ds')
        cls.filepath2 = os.path.join(cls.dirpath, 'file2.ds')

    def assertMain(self, args, stderr_message, exit_code=ExitCode.OK, msg=None):
        buffer = StringIO()
        actual_exit_code = main(args, stderr=buffer)
        self.assertEqual(buffer.getvalue(), stderr_message, msg=msg)
        self.assertEqual(actual_exit_code, exit_code, msg=msg)

    def assertMainRegex(self, args, stderr_regex, exit_code=ExitCode.OK, msg=None):
        buffer = StringIO()
        actual_exit_code = main(args, stderr=buffer)
        self.assertRegex(buffer.getvalue(), stderr_regex, msg=msg)
        self.assertEqual(actual_exit_code, exit_code, msg=msg)

    def test_001_create_files(self):
        """Create new data-space files."""
        self.assertMainRegex(
            [self.filepath1, 'init', '--set-domain', 'file1'],
            r"INFO: created file '.+file1.ds'\n",
        )
        self.assertMainRegex(
            [self.filepath2, 'init'],
            (r"INFO: created file '.+file2.ds'\n"
             r"INFO: domain set to 'file2'\n"),
        )

        # Set unique_id values for testing.
        ds1 = bind_file(self.filepath1, mode='rw')
        ds2 = bind_file(self.filepath2, mode='rw')
        self.unsafe_set_unique_id(ds1, '11111111-1111-1111-1111-111111111111')
        self.unsafe_set_unique_id(ds2, '22222222-2222-2222-2222-222222222222')

    def test_002_add_labels(self):
        """Add label names to both files."""
        self.assertMain(
            [self.filepath1, 'label', 'add', 'lbl1,lbl2,lbl3'],
            "INFO: added label names: 'lbl1', 'lbl2', 'lbl3'\n",
        )
        self.assertMain(
            [self.filepath2, 'label', 'add', 'lbl1', 'lblXXX'],
            "INFO: added label names: 'lbl1', 'lblXXX'\n",
        )

        ds1 = bind_file(self.filepath1, mode='ro')
        self.assertEqual(ds1.index_columns, ['lbl1', 'lbl2', 'lbl3'])

        ds2 = bind_file(self.filepath2, mode='ro')
        self.assertEqual(ds2.index_columns, ['lbl1', 'lblXXX'])

    def test_003_rename_label(self):
        """Rename a label."""
        self.assertMain(
            [self.filepath2, 'label', 'rename', 'lblXXX', 'lbl2'],
            "INFO: renamed label 'lblXXX' -> 'lbl2'\n",
        )

        ds2 = bind_file(self.filepath2, mode='ro')
        self.assertEqual(ds2.index_columns, ['lbl1', 'lbl2'])

    def test_004_add_weight_groups(self):
        """Add weight groups to both files."""
        self.assertMainRegex(
            [self.filepath1, 'weight', 'add', 'wght', '--make-default'],
            "INFO: added index weight group 'wght' to .+file1.ds\n",
        )
        self.assertMainRegex(
            [self.filepath1, 'weight', 'add', 'WGHT_BAD'],
            "INFO: added index weight group 'WGHT_BAD' to .+file1.ds\n",
        )
        self.assertMainRegex(
            [self.filepath2, 'weight', 'add', 'some_weight'],
            ("WARNING: setting default weight group: 'some_weight'\n"
             "INFO: added index weight group 'some_weight' to .+file2.ds\n"),
        )

    def test_005_remove_weight(self):
        self.assertMain(
            [self.filepath1, 'weight', 'remove', 'WGHT_BAD'],
            "INFO: removed weight group 'WGHT_BAD'\n",
        )

    def test_006_update_weight(self):
        self.assertMain(
            [self.filepath1, 'weight', 'update', 'wght', '--description', 'Description of weight.'],
            "INFO: changed description: 'Description of weight.'\n",
        )

    def test_007_rename_weight(self):
        self.assertMain(
            [self.filepath2, 'weight', 'rename', 'some_weight', 'wght'],
            "INFO: renamed weight group 'some_weight' -> 'wght'\n",
        )

    def test_008_import_index(self):
        """Load index records from file."""
        csv_path1 = os.path.join(self.__class__.dirpath, 'file1_index.csv')
        with open(csv_path1, 'w') as f:
            f.write(
                'lbl1,lbl2,lbl3,wght\n'
                'A,z,a,72\n'
                'B,x,b,37.5\n'
                'B,y,c,62.5\n'
                'C,x,d,75\n'
                'C,y,e,25\n'
                'D,x,f,25\n'
                'D,x,g,0\n'
                'D,y,h,50\n'
                'D,y,i,25\n'
            )
        self.addCleanup(lambda: os.remove(csv_path1))

        self.assertMain(
            [self.filepath1, 'index', 'import', csv_path1],
            ('INFO: loaded 9 index labels\n'
             'INFO: loaded 9 index weights\n'),
        )

        csv_path2 = os.path.join(self.__class__.dirpath, 'file2_index.csv')
        with open(csv_path2, 'w') as f:
            f.write(
                'lbl1,lbl2,wght\n'
                'A,Athens,25\n'
                'A,Boston,75\n'
                'B,Charleston,80\n'
                'C,Dover,25\n'
                'C,Erie,75\n'
                'D,Fayetteville,37.5\n'
                'D,Greensboro,43.75\n'
                'D,Hartford,31.25\n'
                'D,Irvine,31.25\n'
            )
        self.addCleanup(lambda: os.remove(csv_path2))

        self.assertMain(
            [self.filepath2, 'index', 'import', csv_path2],
            ('INFO: loaded 9 index labels\n'
             'INFO: loaded 9 index weights\n'),
        )

    def test_009_export_index(self):
        """Write index records to drive."""
        csv_path = os.path.join(self.__class__.dirpath, 'index-file1.csv')

        self.assertMainRegex(
            [self.filepath1, 'index', 'export', csv_path],
            ("INFO: written 10 records\n"
             "INFO: saved to '.+index-file1.csv'\n"),
        )
        # Add clean-up file created by "export" command.
        self.addCleanup(lambda: os.remove(csv_path))

        with open(csv_path) as f:
            csv_contents = f.read()

        expected = (
            'file1_index_code,lbl1,lbl2,lbl3,wght\n'
            '0X27B3B62D,-,-,-,0.0\n'
            '1XA0157D6E,A,z,a,72.0\n'
            '2XF38F26EA,B,x,b,37.5\n'
            '3X7429EDA9,B,y,c,62.5\n'
            '4X54BB91E2,C,x,d,75.0\n'
            '5XD31D5AA1,C,y,e,25.0\n'
            '6X80870125,D,x,f,25.0\n'
            '7X0721CA66,D,x,g,0.0\n'
            '8XC1A3F9B3,D,y,h,50.0\n'
            '9X460532F0,D,y,i,25.0\n'
        )
        self.assertEqual(csv_contents, expected)

    def test_010_add_partitions(self):
        """Add partition definitions to both files."""
        # Add two partitions to filepath1.
        self.assertMain(
            [self.filepath1, 'partition', 'add', 'lbl1'],
            "INFO: added partition definition: {'lbl1'}\n",
        )
        self.assertMain(
            [self.filepath1, 'partition', 'add', 'lbl1', 'lbl2'],
            "INFO: added partition definition: {'lbl1', 'lbl2'}\n",
        )
        # Add one partition to filepath2.
        self.assertMain(
            [self.filepath2, 'partition', 'add', 'lbl1'],
            "INFO: added partition definition: {'lbl1'}\n",
        )

    def test_011_add_attributes(self):
        """Add an attribute name to filepath1."""
        self.assertMain(
            [self.filepath1, 'attribute', 'add', 'code'],
            "INFO: added attribute columns: 'code'\n",
        )

    def test_012_import_quantities(self):
        """Load quantity records from CSV file."""
        csv_path = os.path.join(self.__class__.dirpath, 'file1_quantity.csv')
        with open(csv_path, 'w') as f:
            f.write(
                'lbl1,lbl2,lbl3,code,quantity\n'
                '-,-,-,foo,5\n'
                'A,z,a,foo,100\n'
                'B,x,b,foo,100\n'
                'B,y,c,bar,100\n'
                'C,x,d,bar,100\n'
                'C,y,e,bar,100\n'
                'D,x,f,bar,100\n'
                'D,x,g,baz,100\n'
                'D,y,h,baz,100\n'
                'D,y,i,baz,100\n'
            )
        self.addCleanup(lambda: os.remove(csv_path))

        self.assertMain(
            [self.filepath1, 'quantity', 'import', csv_path],
            'INFO: loaded 10 quantities\n',
        )

    def test_013_export_quantity(self):
        """Write quantity records to drive."""
        csv_path = os.path.join(self.__class__.dirpath, 'quantity-file1.csv')

        self.assertMainRegex(
            [self.filepath1, 'quantity', 'export', csv_path],
            (r"INFO: written 10 records\n"
             r"INFO: saved to '.+quantity-file1.csv'\n"),
        )
        # Add clean-up for file created by "export" command.
        self.addCleanup(lambda: os.remove(csv_path))

        with open(csv_path) as f:
            csv_contents = f.read()

        expected = (
            'domain,lbl1,lbl2,lbl3,code,quantity\n'
            'file1,-,-,-,foo,5.0\n'
            'file1,A,z,a,foo,100.0\n'
            'file1,B,x,b,foo,100.0\n'
            'file1,B,y,c,bar,100.0\n'
            'file1,C,x,d,bar,100.0\n'
            'file1,C,y,e,bar,100.0\n'
            'file1,D,x,f,bar,100.0\n'
            'file1,D,x,g,baz,100.0\n'
            'file1,D,y,h,baz,100.0\n'
            'file1,D,y,i,baz,100.0\n'
        )
        self.assertEqual(csv_contents, expected)

    def test_014_add_link(self):
        """Create a link named "population" between file1.ds and file2.ds."""
        self.assertMain(
            [self.filepath1, ':', self.filepath2, 'add', 'population'],
            ("INFO: adding link 'file1.ds' -> file2.ds\n"
             "WARNING: setting default link: 'population'\n"
             "INFO: adding link 'file1.ds' <- file2.ds\n"
             "WARNING: setting default link: 'population'\n"),
        )

    def test_015_add_and_remove_link(self):
        """Create a second link named "count" and then remove it."""
        # Add a second link to each file.
        self.assertMain(
            [self.filepath1, ':', self.filepath2, 'add', 'counts'],
            ("INFO: adding link 'file1.ds' -> file2.ds\n"
             "INFO: adding link 'file1.ds' <- file2.ds\n"),
        )
        self.assertEqual(len(bind_file(self.filepath1, mode='ro').get_links()), 2)
        self.assertEqual(len(bind_file(self.filepath2, mode='ro').get_links()), 2)

        # Remove the second link leaving only one remaining link.
        self.assertMain(
            [self.filepath1, ':', self.filepath2, 'remove', 'counts'],
            "INFO: removed 'counts' link from FILE1 and FILE2\n",
        )
        self.assertEqual(len(bind_file(self.filepath1, mode='ro').get_links()), 1)
        self.assertEqual(len(bind_file(self.filepath2, mode='ro').get_links()), 1)

    def test_016_import_mapping(self):
        csv_path = os.path.join(self.__class__.dirpath, 'file1_file2_mapping.csv')
        with open(csv_path, 'w') as f:
            f.write(
                'index_code,population,index_code\n'
                '0X27B3B62D,0.0,0X7054347B\n'
                '1XA0157D6E,25.0,1XF7F2FF38\n'
                '1XA0157D6E,25.0,2XA468A4BC\n'
                '2XF38F26EA,50.0,3X23CE6FFF\n'
                '3X7429EDA9,50.0,3X23CE6FFF\n'
                '4X54BB91E2,55.0,4X035C13B4\n'
                '5XD31D5AA1,45.0,5X84FAD8F7\n'
                '0X27B3B62D,5.0,5X84FAD8F7\n'
                '6X80870125,100.0,6XD7608373\n'
                '7X0721CA66,90.0,7X50C64830\n'
                '7X0721CA66,10.0,0X7054347B\n'
                '8XC1A3F9B3,100.0,8X96447BE5\n'
                '9X460532F0,100.0,9X11E2B0A6\n'
            )
        self.addCleanup(lambda: os.remove(csv_path))

        self.assertMain(
            [self.filepath1, ':', self.filepath2, 'import', csv_path],
            ('INFO: matching FILE1 index records\n'
             'INFO: matching FILE2 index records\n'
             'INFO: loading mappings: FILE1 -> FILE2\n'
             'INFO: loaded 12 mappings\n'
             'INFO: mapping is complete\n'
             'INFO: loading mappings: FILE1 <- FILE2\n'
             'INFO: loaded 12 mappings\n'
             'INFO: mapping is complete\n'),
        )

    def test_017_export_mapping(self):
        """Write mapping records to drive."""
        csv_path = os.path.join(self.__class__.dirpath, 'mapping-file1-file2.csv')

        self.assertMainRegex(
            [self.filepath1, ':', self.filepath2, 'export', csv_path],
            (r"INFO: written 13 records\n"
             r"INFO: saved to '.+mapping-file1-file2.csv'\n"),
        )
        # Add clean-up for file created by "export" command.
        self.addCleanup(lambda: os.remove(csv_path))

        with open(csv_path) as f:
            csv_contents = f.read()

        expected = (
            'file1_index_code,lbl1,lbl2,lbl3,population,file2_index_code,lbl1,lbl2\n'
            '0X27B3B62D,-,-,-,0.0,0X7054347B,-,-\n'
            '0X27B3B62D,-,-,-,5.0,5X84FAD8F7,C,Erie\n'
            '1XA0157D6E,A,z,a,25.0,1XF7F2FF38,A,Athens\n'
            '1XA0157D6E,A,z,a,25.0,2XA468A4BC,A,Boston\n'
            '2XF38F26EA,B,x,b,50.0,3X23CE6FFF,B,Charleston\n'
            '3X7429EDA9,B,y,c,50.0,3X23CE6FFF,B,Charleston\n'
            '4X54BB91E2,C,x,d,55.0,4X035C13B4,C,Dover\n'
            '5XD31D5AA1,C,y,e,45.0,5X84FAD8F7,C,Erie\n'
            '6X80870125,D,x,f,100.0,6XD7608373,D,Fayetteville\n'
            '7X0721CA66,D,x,g,10.0,0X7054347B,-,-\n'
            '7X0721CA66,D,x,g,90.0,7X50C64830,D,Greensboro\n'
            '8XC1A3F9B3,D,y,h,100.0,8X96447BE5,D,Hartford\n'
            '9X460532F0,D,y,i,100.0,9X11E2B0A6,D,Irvine\n'
        )
        self.assertEqual(csv_contents, expected)

    def test_018_disaggregate_translate(self):
        """Test disaggregation using API (not CLI at the moment)."""
        ds1 = bind_file(self.filepath1, mode='ro')
        ds2 = bind_file(self.filepath2, mode='ro')
        result_iter = ds1() >> ds2  # <- Disaggregate and translate.

        self.assertEqual(
            result_iter.columns,
            ['lbl1', 'lbl2', 'code', 'domain', 'value'],
        )

        self.assertEqual(
            set(result_iter),
            {('-', '-',            'foo', 'file1',   5.0),
             ('-', '-',            'baz', 'file1',  10.0),
             ('A', 'Athens',       'foo', 'file1',  50.0),
             ('A', 'Boston',       'foo', 'file1',  50.0),
             ('B', 'Charleston',   'foo', 'file1', 100.0),
             ('B', 'Charleston',   'bar', 'file1', 100.0),
             ('C', 'Dover',        'bar', 'file1', 100.0),
             ('C', 'Erie',         'bar', 'file1', 100.0),
             ('D', 'Fayetteville', 'bar', 'file1', 100.0),
             ('D', 'Greensboro',   'baz', 'file1',  90.0),
             ('D', 'Hartford',     'baz', 'file1', 100.0),
             ('D', 'Irvine',       'baz', 'file1', 100.0)},
        )
