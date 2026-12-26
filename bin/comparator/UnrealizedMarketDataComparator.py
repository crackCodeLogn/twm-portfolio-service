import csv
import json
import math
import sys
from abc import ABC, abstractmethod


class Node:
    def __init__(self, account_type: str, symbol: str, qty: float, acb: float, total_book_cost: float,
                 total_current_cost: float, pnl: float):
        self.account_type = account_type
        self.symbol = symbol
        self.qty = qty
        self.acb = acb
        self.total_book_cost = total_book_cost
        self.total_current_cost = total_current_cost
        self.pnl = pnl

    def get_key(self) -> str:
        return f"{self.account_type}|{self.symbol}"

    def __repr__(self) -> str:
        return json.dumps(self.__dict__, indent=2)


class Reader(ABC):

    @abstractmethod
    def read(self, filepath: str) -> dict[str, Node]:
        pass


def _strip_cell(val: str) -> str:
    return val[1:-1] if val and val[0] == '"' and val[-1] == '"' else val


def _strip_cell_to_float(val: str) -> float:
    return float(_strip_cell(val))


class RemoteReader(Reader):
    def read(self, filepath: str) -> dict[str, Node]:
        data: dict[str, Node] = {}

        with open(filepath, mode='r', newline='') as file:
            file_data = csv.DictReader(file)

            for row in file_data:
                # print(row)  # debug
                if 'As of ' in row['Account Name']: continue

                account_type = row['Account Type'].upper()
                # overrides
                if account_type == 'NON-REGISTERED': account_type = 'NR'

                symbol = row['Symbol']
                symbol = symbol[:-3] if symbol[-3:] == '.TO' else symbol
                symbol = symbol[:-2] if symbol[-2:] == '.V' else symbol
                # overrides
                if symbol == 'BEP': symbol = 'BEP-UN'
                if symbol == 'CAR.UN': symbol = 'CAR-UN'
                if symbol == 'CRT.UN': symbol = 'CRT-UN'
                if symbol == 'GRT.UN': symbol = 'GRT-UN'
                if symbol == 'CAD': continue

                # name = row['Name']

                qty = float(row['Quantity'])
                total_book_cost = float(row['Book Value (CAD)'])
                acb = total_book_cost / qty
                total_current_cost = float(row['Market Value'])
                pnl = float(row['Market Unrealized Returns'])

                node = Node(account_type, symbol, qty, acb, total_book_cost, total_current_cost, pnl)
                key = node.get_key()
                if key in data:
                    print(f"Duplicate key already present => key: {key}, node: {node}")
                data[key] = node
        return data

    """
    def read_deprecated(self, filepath: str) -> dict[str, Node]:
        data: dict[str, Node] = {}

        with open(filepath) as file:
            column_index_map = {}
            line_cnt = 0
            for line in file.readlines():
                line = line.strip()
                print(line)  # debug
                pts = line.split(",")
                if line_cnt == 0:  # header line
                    for index, col in enumerate(pts):
                        column_index_map[col] = index
                    print(column_index_map)
                else:
                    account_type = _strip_cell(pts[column_index_map['Account Type']])
                    symbol = _strip_cell(pts[column_index_map['Symbol']])
                    qty = _strip_cell_to_float(pts[column_index_map['Quantity']])
                    total_book_cost = _strip_cell_to_float(pts[column_index_map['Book Value (CAD)']])
                    acb = total_book_cost / qty
                    total_current_cost = _strip_cell_to_float(pts[column_index_map['Market Value']])
                    pnl = _strip_cell_to_float(pts[column_index_map['Market Unrealized Returns']])

                    node = Node(account_type, symbol, qty, acb, total_book_cost, total_current_cost, pnl)
                    data[node.get_key()] = node

                line_cnt += 1
    """


class LocalReader(Reader):
    def read(self, filepath: str) -> dict[str, Node]:
        data: dict[str, Node] = {}

        with open(filepath, mode='r', newline='') as file:
            file_data = csv.DictReader(file, delimiter="|")

            for row in file_data:
                # print(row)  # debug

                account_type = row['AccountType']
                symbol = row['Symbol']
                symbol = symbol[:-3] if symbol[-3:] == '.TO' else symbol
                symbol = symbol[:-2] if symbol[-2:] == '.V' else symbol

                qty = float(row['Quantity'])
                total_book_cost = float(row['TotalBookCost'])
                acb = float(row['ACB'])
                total_current_cost = float(row['TotalCurrentCost'])
                pnl = float(row['PnL'])

                node = Node(account_type, symbol, qty, acb, total_book_cost, total_current_cost, pnl)
                key = node.get_key()
                if key in data:
                    print(f"Duplicate key already present => key: {key}, node: {node}")
                data[key] = node
        return data


def compare(data_remote: dict[str, Node], data_local: dict[str, Node]):
    keys_in_remote_only = []
    keys_in_local_only = []

    for key in data_local:
        if key not in data_remote: keys_in_local_only.append(key)

    for key in data_remote:
        if key not in data_local: keys_in_remote_only.append(key)

    print("\nData present in remote only")
    for key in keys_in_remote_only:
        print(f"{key} -> {data_remote[key]}")

    print("\nData present in local only")
    for key in keys_in_local_only:
        print(f"{key} -> {data_local[key]}")

    mismatching_qty_map = {}
    mismatching_acb_map = {}
    # now intersecting keys qty and acb should match
    print("\nData present in both -> qty and cost diff")
    for key in data_remote:
        if key not in data_local: continue

        node_local = data_local[key]
        node_remote = data_remote[key]

        delta_qty = math.isclose(node_local.qty, node_remote.qty, abs_tol=1e-3)
        if not delta_qty:
            print(f"Mismatching QTY: {key} => R: {node_remote.qty} x L: {node_local.qty} => {delta_qty}")  # debug
            mismatching_qty_map[key] = f"QTY: {key} => R: {node_remote.qty} x L: {node_local.qty}"

        delta_acb = math.isclose(node_local.acb, node_remote.acb, abs_tol=1e-2)
        if not delta_acb:
            print(f"Mismatching ACB: {key} => R: {node_remote.acb} x L: {node_local.acb} => {delta_acb}")  # debug
            mismatching_acb_map[key] = f"ACB: {key} => R: {node_remote.acb} x L: {node_local.acb}"

    print("==============")
    print("QTY diff")
    for mm in mismatching_qty_map:
        print(f"\t>> {mm} => {mismatching_qty_map[mm]}")

    print("==============")
    print("ACB diff")
    for mm in mismatching_acb_map:
        print(f"\t>> {mm} => {mismatching_acb_map[mm]}")
    print("==============")


if __name__ == '__main__':
    print("Starting Comparator")
    file_remote = sys.argv[1]
    file_local = sys.argv[2]

    reader_remote = RemoteReader()
    data_remote = reader_remote.read(file_remote)
    # print(data_remote) # debug
    print(f"Extracted {len(data_remote)} keys from remote src file")

    reader_local = LocalReader()
    data_local = reader_local.read(file_local)
    # print(data_local) # debug
    print(f"Extracted {len(data_local)} keys from local src file")

    compare(data_remote, data_local)
