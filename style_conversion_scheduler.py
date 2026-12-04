import asyncio
from pathlib import Path

from ecac.runtime import (
    EcacRuntime,
    StyleConversionSettings,
    buildRuntime,
)


async def _stopWorkerAndWait(
    *,
    runtime: EcacRuntime,
    worker_task: asyncio.Task,
) -> None:
    await runtime.worker.stop()
    await worker_task


async def _cancelAndDrain(
    worker_task: asyncio.Task,
) -> None:
    if not worker_task.done():
        worker_task.cancel()

    try:
        await worker_task
    except asyncio.CancelledError:
        pass


async def _closeV2Runner(runtime: EcacRuntime) -> None:
    runner = runtime.v2_runner
    if runner is None:
        return

    close_task = asyncio.create_task(runner.close())
    try:
        await asyncio.shield(close_task)
    except asyncio.CancelledError:
        while not close_task.done():
            try:
                await asyncio.shield(close_task)
            except asyncio.CancelledError:
                continue
        close_task.result()
        raise


class StyleConversionScheduler:
    def __init__(
        self,
        *,
        collection,
        markdown_root: Path,
        convert_result_root: Path,
        settings: StyleConversionSettings,
    ) -> None:
        self._collection = collection
        self._markdown_root = markdown_root
        self._convert_result_root = convert_result_root
        self._settings = settings
        self._runtime = None
        self._worker_task = None

    def start(self) -> None:
        if not self._settings.enabled:
            return
        if self._worker_task is not None:
            return

        loop = asyncio.get_running_loop()
        runtime = buildRuntime(
            collection=self._collection,
            markdown_root=self._markdown_root,
            convert_result_root=(
                self._convert_result_root
            ),
            settings=self._settings,
        )
        self._runtime = runtime
        worker_coroutine = runtime.worker.run()
        try:
            worker_task = loop.create_task(
                worker_coroutine,
                name="ECAC-StyleConversion-Worker",
            )
        except Exception:
            worker_coroutine.close()
            self._runtime = None
            self._worker_task = None
            raise

        self._worker_task = worker_task

    async def stop(self) -> None:
        runtime = self._runtime
        worker_task = self._worker_task
        if runtime is None or worker_task is None:
            return

        try:
            try:
                await asyncio.wait_for(
                    _stopWorkerAndWait(
                        runtime=runtime,
                        worker_task=worker_task,
                    ),
                    timeout=(
                        self._settings
                        .shutdown_timeout_seconds
                    ),
                )
            except TimeoutError:
                await _cancelAndDrain(worker_task)
                raise
            except asyncio.CancelledError:
                await _cancelAndDrain(worker_task)
                raise
        finally:
            try:
                await _closeV2Runner(runtime)
            finally:
                self._runtime = None
                self._worker_task = None

    @property
    def isRunning(self) -> bool:
        return (
            self._worker_task is not None
            and not self._worker_task.done()
        )
