# *************************************************************************** #
#                                                                             #
#                                                         :::      ::::::::   #
#   data_stream.py                                      :+:      :+:    :+:   #
#                                                     +:+ +:+         +:+     #
#   By: ttezcan <ttezcan@student.42istanbul.com.tr> +#+  +:+       +#+        #
#                                                 +#+#+#+#+#+   +#+           #
#   Created: 2026/08/17 20:08:22 by ttezcan            #+#    #+#             #
#   Updated: 2026/09/05 19:11:11 by ttezcan           ###   ########.fr       #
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

    def output(self) -> tuple[int, str]:
        return super().output()

    def validate(self, data: Any) -> bool:
        value = False
        if isinstance(data, list):
            for i in data:
                if type(i) is int or type(i) is float:
                    value = True
                else:
                    return False
            self.validation = True
        elif type(data) is int or type(data) is float:
            value = True
            self.validation = True
        return value

    def ingest(self, data:
               Any) -> None:
        if self.validation is False:
            raise TypeError
        if type(data) is list:
            for i in data:
                if self.validate(i):
                    self.data_holder[self.rank] = i
                    self.rank += 1
                self.validation = False
        elif self.validate(data):
            self.data_holder[self.rank] = data
            self.rank += 1
            self.validation = False
        else:
            raise TypeError("Got exception: Improper numeric data")


class TextProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__()

    def output(self) -> tuple[int, str]:
        return super().output()

    def validate(self, data: Any) -> bool:
        value = False
        if isinstance(data, list):
            for i in data:
                if type(i) is str:
                    value = True
                else:
                    return False
            self.validation = True
        if type(data) is str:
            value = True
            self.validation = True
        return value

    def ingest(self, data:
               Any) -> None:
        if self.validation is False:
            raise TypeError
        if type(data) is list:
            for i in data:
                if self.validate(i):
                    self.data_holder[self.rank] = i
                    self.rank += 1
                self.validation = False
        elif self.validate(data):
            self.data_holder[self.rank] = data
            self.rank += 1
            self.validation = False
        else:
            raise TypeError("Got exception: Improper string data")


class LogProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__()

    def output(self) -> tuple[int, str]:
        return super().output()

    def validate(self, data: Any) -> bool:
        value = False
        if isinstance(data, list):
            for i in data:
                if type(i) is dict:
                    value = True
                else:
                    return False
                self.validation = True
        if type(data) is dict:
            self.validation = True
            value = True
        return value

    def ingest(self, data:
               Any) -> None:
        if self.validation is False:
            raise TypeError
        if type(data) is list:
            for i in data:
                if self.validate(i):
                    self.data_holder[self.rank] = i
                    self.rank += 1
                self.validation = False
        elif self.validate(data):
            self.data_holder[self.rank] = data
            self.rank += 1
            self.validation = False
        else:
            raise TypeError("Got exception: Improper log data")


class DataStream:

    def __init__(self) -> None:
        self.processor: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processor.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for i in stream:
            handled = False
            for j in self.processor:
                if j.validate(i):
                    j.ingest(i)
                    handled = True
                    break
            if not handled:
                print(
                    f"DataStream error - Can't process element in stream: {i}")

    def print_processors_stats(self) -> None:
        if self.processor:
            for i in self.processor:
                print(
                    f"{i.__class__.__name__}: total {i.rank} items processed,"
                    "remaining "
                    f"{i.rank - i.output_rank} on processor")
        else:
            raise TypeError("No processor found, no data")


def main() -> None:
    print("=== Code Nexus - Data Processor ===\n")
    print("Initialize Data Stream...")
    print("=== DataStream statistics ===")
    data_stream = DataStream()
    numproc = NumericProcessor()
    txtproc = TextProcessor()
    logproc = LogProcessor()

    try:
        data_stream.print_processors_stats()
    except TypeError as te:
        print(f"{te}\n")
    print("Registering Numeric Processor")
    data_stream.register_processor(numproc)
    first_batch: list[Any] = ['Hello world',
                              [3.14, -1, 2.71],
                              [{'log_level': 'WARNING',
                                'log_message':
                                'Telnet access! Use ssh instead'},
                               {'log_level': 'INFO',
                                'log_message': 'User wil is connected'}],
                              42, ['Hi', 'five']]
    print(f"Send first batch of data on stream: {first_batch}")
    data_stream.process_stream(first_batch)
    print("== DataStream statistics ==")
    try:
        data_stream.print_processors_stats()
    except TypeError as te:
        print(f"{te}\n")
    print("\nRegistering other data processors")
    data_stream.register_processor(txtproc)
    data_stream.register_processor(logproc)
    print("Send the same batch again")
    data_stream.process_stream(first_batch)
    print("== DataStream statistics ==")
    try:
        data_stream.print_processors_stats()
    except TypeError as te:
        print(f"{te}\n")
    print("\nConsume some elements from the data processors: Numeric 3, "
          "Text 2,"
          " Log 1")
    try:
        for _ in range(3):
            numproc.output()
    except TypeError as te:
        print(f"{te}\n")
    try:
        for _ in range(2):
            txtproc.output()
    except TypeError as te:
        print(f"{te}\n")
    try:
        for _ in range(1):
            logproc.output()
    except TypeError as te:
        print(f"{te}\n")
    print("== DataStream statistics ==")
    try:
        data_stream.print_processors_stats()
    except TypeError as te:
        print(f"{te}\n")


if __name__ == "__main__":
    main()
