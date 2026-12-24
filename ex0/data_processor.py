#!/usr/bin/env python3
# *************************************************************************** #
#                                                                             #
#                                                         :::      ::::::::   #
#   data_processor.py                                   :+:      :+:    :+:   #
#                                                     +:+ +:+         +:+     #
#   By: ttezcan <ttezcan@student.42istanbul.com.tr> +#+  +:+       +#+        #
#                                                 +#+#+#+#+#+   +#+           #
#   Created: 2026/08/17 20:08:22 by ttezcan            #+#    #+#             #
#   Updated: 2026/09/16 19:16:11 by ttezcan           ###   ########.fr       #
#                                                                             #
# *************************************************************************** #

from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):

    def __init__(self) -> None:
        self.data_holder: dict[Any, Any] = {}
        self.rank = 0
        self.output_rank = 0
        self.validation = False

    def output(self) -> tuple[int, str]:
        if self.output_rank in self.data_holder:
            a = (self.output_rank, self.data_holder[self.output_rank])
            del self.data_holder[self.output_rank]
            self.output_rank += 1
        else:
            raise TypeError("There is no data in dictionary")
        return a

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass


class NumericProcessor(DataProcessor):

    def __init__(self) -> None:
        super().__init__()

    def validate(self, data: Any) -> bool:
        self.validation = True
        value = False
        if isinstance(data, list):
            for i in data:
                if type(i) is int or type(i) is float:
                    value = True
                else:
                    return False
        if type(data) is int or type(data) is float:
            value = True
        return value

    def ingest(self, data: int | float | list[int | float]) -> None:
        if self.validation is False:
            raise TypeError
        if type(data) is list:
            for i in data:
                if self.validate(i):
                    self.data_holder[self.rank] = str(i)
                    self.rank += 1
                self.validation = False
        elif self.validate(data):
            self.data_holder[self.rank] = str(data)
            self.rank += 1
            self.validation = False
        else:
            raise TypeError("Got exception: Improper numeric data")


class TextProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__()

    def validate(self, data: Any) -> bool:
        self.validation = True
        value = False
        if isinstance(data, list):
            for i in data:
                if type(i) is str:
                    value = True
                else:
                    return False
        if type(data) is str:
            value = True
        return value

    def ingest(self, data: str | list[str]) -> None:
        if self.validation is False:
            raise TypeError
        if type(data) is list:
            for i in data:
                if self.validate(i):
                    self.data_holder[self.rank] = str(i)
                    self.rank += 1
                self.validation = False
        elif self.validate(data):
            self.data_holder[self.rank] = str(data)
            self.rank += 1
            self.validation = False
        else:
            raise TypeError("Got exception: Improper string data")


class LogProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__()

    def validate(self, data: Any) -> bool:
        self.validation = True
        value = False
        if isinstance(data, list):
            for i in data:
                if type(i) is dict:
                    value = True
                else:
                    return False
        if type(data) is dict:
            value = True
        return value

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if self.validation is False:
            raise TypeError
        if isinstance(data, list):
            for i in data:
                if self.validate(i):
                    self.data_holder[self.rank] = (
                        f"{list(i.items())[0][1]}: {list(i.items())[1][1]}"
                    )
                    self.rank += 1
                self.validation = False
        elif self.validate(data):
            data.items()
            self.data_holder[self.rank] = (
                f"{list(data.items())[0][1]}: {list(data.items())[1][1]}"
            )
            self.rank += 1
            self.validation = False
        else:
            raise TypeError("Got exception: Improper log data")


def main() -> None:
    print("=== Code Nexus - Data Processor ===\n")
    print("Testing Numeric Processor...")
    numproc = NumericProcessor()
    try:
        print(f"Trying the validate input '42': {numproc.validate(42)}")
    except TypeError as te:
        print(f"{te}")
    try:
        print(
            f"Trying the validate input 'Hello': {numproc.validate('Hello')}"
        )
    except TypeError as te:
        print(f"{te}")
    try:
        print(
            "Test invalid ingestion of string 'foo' without prior validation:"
        )
        numproc.ingest("foo")
    except TypeError as te:
        print(f"{te}")
    try:
        proccess_data_int: list[int | float] = [1, 2, 3, 4, 5]
        print(f"Processing data: {proccess_data_int}")
        numproc.ingest(proccess_data_int)
        print("Extracting 3 values...")
        for i in range(3):
            print(f"Numeric value {i}: {numproc.output()[1]}")
    except TypeError as te:
        print(f"{te}")
    print()

    print("Testing Text Processor...")
    txtproc = TextProcessor()
    try:
        print(f"Trying to validate input '42': {txtproc.validate(42)}")
    except TypeError as te:
        print(f"{te}")
    try:
        proccess_data_str = ["Hello", "42", "World"]
        print(f"Processing data: {proccess_data_str}")
        txtproc.ingest(proccess_data_str)
        print("Extracting 1 values...")
        for i in range(1):
            print(f"Text value {i}: {txtproc.output()[1]}")

    except TypeError as te:
        print(f"{te}")
    print()
    print("Testing Log Processor...")
    logproc = LogProcessor()
    print(f"Trying to validate input 'Hello': {logproc.validate('Hello')}")
    proccess_data_log = [
        {"log_level": "NOTICE", "log_message": "Connection to server"},
        {"log_level": "ERROR", "log_message": "Unauthorized access!!"},
    ]
    print(f"Processing data: {proccess_data_log}")
    logproc.ingest(proccess_data_log)
    print("Extracting 2 values...")
    try:
        for i in range(2):
            print(f"Log entry {i}: {logproc.output()[1]}")
    except TypeError as te:
        print(f"{te}")


if __name__ == "__main__":
    main()
