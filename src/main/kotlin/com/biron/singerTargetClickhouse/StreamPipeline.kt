package com.biron.singerTargetClickhouse

import arrow.fx.coroutines.parMap
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jsonMapper
import com.fasterxml.jackson.module.kotlin.kotlinModule
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import java.io.InputStream
import java.io.Writer
import java.util.concurrent.ArrayBlockingQueue

private val logger = KotlinLogging.logger {}
private val outMapper: ObjectMapper = jsonMapper { addModule(kotlinModule()) }

// Sized to absorb normal bursts and bridge STATE-barrier / HTTP-close waits without ballooning peak memory if the consumer stalls.
private const val PARSE_QUEUE_CAPACITY = 1024
private const val PARSER_THREAD_JOIN_TIMEOUT_MS = 5_000L

private sealed class ParseSignal {
	data class Msg(val message: TargetMessage) : ParseSignal()
	data class Err(val cause: Throwable) : ParseSignal()
	data object Eof : ParseSignal()
}

/**
 * Reads a Singer-formatted message stream and dispatches each message to the right handler.
 *
 * The Jackson parser runs on a dedicated producer thread: while the consumer blocks on
 * flushes / STATE commits, the producer keeps parsing into a bounded queue, which gives
 * backpressure so the producer cannot outrun the consumer.
 */
class StreamPipeline private constructor(
	private val config: TargetConfig,
	private val ch: TargetConnection,
	private val streamProcessorFactory: StreamProcessorFactory,
) {

	companion object {
		fun forConfig(
			config: TargetConfig,
			connectionFactory: (TargetConfig) -> TargetConnection = ::ClickhouseConnection,
			streamProcessorFactory: StreamProcessorFactory = StreamProcessor.Companion::create,
		): StreamPipeline = StreamPipeline(config, connectionFactory(config), streamProcessorFactory)
	}

	fun run(input: InputStream, output: Writer, streamsToReplace: List<String> = emptyList()) {
		// Logged once here, not per message: ACTIVE_STREAMS can repeat many times in a run.
		if (config.ignoreActiveStreams) logger.info { "ignore_active_streams is set: ACTIVE_STREAMS messages will rename no table." }
		val stateComments = config.stateCommentKey?.takeIf { it.isNotBlank() }?.let { key ->
			logger.info { "state_comment_key is set: each stream's bookmark is kept in its root table's comment, under [$key]." }
			StateComments(ch, key, config.subtableSeparator).apply { reload() }
		}
		val state = ProcessingState(streamsToReplace.toMutableList(), ch.listTables().toMutableList(), stateComments)
		val processors = linkedMapOf<String, StreamProcessor>()
		val errSink = ErrorSink()
		val queue = ArrayBlockingQueue<ParseSignal>(PARSE_QUEUE_CAPACITY)
		val producerThread = startParserThread(input, queue)

		try {
			consumeMessages(queue, errSink) { msg, lineCount ->
				processLine(msg, processors, state, lineCount, output, errSink)
			}
		} finally {
			producerThread.apply {
				interrupt()
				join(PARSER_THREAD_JOIN_TIMEOUT_MS)
			}
		}
		output.flush()
		logger.info { "done reading lines" }

		errSink.thrownOrNull()?.let { throw it }
		inParallel(processors.values) { it.finalizeProcessing() }
		reclaimDeletedRows(state.runTables.keys)
	}

	/** After the finalize step, whose OPTIMIZE already dropped the deleted rows of the parts it merged. */
	private fun reclaimDeletedRows(tables: Set<String>) {
		val reclaimer = DeletedRowsReclaimer(ch, config.deletedRowsReclaimRatio)
		inParallel(reclaimer.tablesWithDeletedRows(tables)) { reclaimer.reclaim(it) }
	}

	private fun startParserThread(input: InputStream, queue: ArrayBlockingQueue<ParseSignal>): Thread {
		val parser = TargetMessageParser(
			subtableSeparator = config.subtableSeparator,
			translateValues = config.translateValues,
		)
		return Thread({
			try {
				parser.createParser(input).use { p ->
					while (!Thread.currentThread().isInterrupted) {
						val msg = parser.readNext(p)
						if (msg == null) {
							queue.put(ParseSignal.Eof)
							return@use
						}
						queue.put(ParseSignal.Msg(msg))
					}
				}
			} catch (_: InterruptedException) {
				// Consumer asked us to stop — drop out cleanly.
			} catch (e: Throwable) {
				try {
					queue.put(ParseSignal.Err(e))
				} catch (_: InterruptedException) {
					// Consumer is gone — nothing to do.
				}
			}
		}, "singer-parser").apply {
			isDaemon = true
			start()
		}
	}

	private fun consumeMessages(
		queue: ArrayBlockingQueue<ParseSignal>,
		errSink: ErrorSink,
		dispatch: (TargetMessage, Int) -> Unit,
	) {
		var lineCount = 0
		while (errSink.thrownOrNull() == null) {
			when (val sig = queue.take()) {
				is ParseSignal.Msg -> {
					try {
						dispatch(sig.message, lineCount)
					} catch (e: Throwable) {
						errSink.abort(e)
					}
					lineCount++
				}

				is ParseSignal.Err -> errSink.abort(sig.cause)
				is ParseSignal.Eof -> return
			}
		}
	}

	private fun <T> inParallel(items: Collection<T>, action: (T) -> Unit) {
		if (items.isEmpty()) return
		runBlocking(Dispatchers.Default) {
			coroutineScope {
				items.parMap(context = Dispatchers.IO, concurrency = config.finalizeConcurrency.coerceAtLeast(1)) { action(it) }
			}
		}
	}

	private fun processLine(
		msg: TargetMessage,
		processors: MutableMap<String, StreamProcessor>,
		state: ProcessingState,
		lineCount: Int,
		output: Writer,
		errSink: ErrorSink,
	) {
		when (msg) {
			is TargetMessage.Schema -> handleSchema(msg, processors, state)
			is TargetMessage.Record -> requireProcessor(processors, msg.stream).processRecord(msg.row, lineCount, errSink::abort)
			is TargetMessage.DeletedRecord -> requireProcessor(processors, msg.stream).processDeletedRecord(msg.row)
			is TargetMessage.State -> handleState(msg, processors, state, output, errSink)
			is TargetMessage.ActiveStreams -> {
				// Even when ignore_active_streams is set: it only turns off the renames, the listed streams are still synced.
				state.stateComments?.streamsInRun(msg.streams)
				if (!config.ignoreActiveStreams) handleActiveStreams(msg, processors.keys, state)
			}
			is TargetMessage.Unknown -> logger.warn {
				"Message type not handled at line $lineCount starting with [${msg.raw.take(50)}]"
			}
		}
	}

	private fun requireProcessor(processors: Map<String, StreamProcessor>, stream: String): StreamProcessor =
		processors[stream] ?: error("Record message received before Schema is defined for stream [$stream]")

	private fun handleSchema(
		msg: TargetMessage.Schema,
		processors: MutableMap<String, StreamProcessor>,
		state: ProcessingState,
	) {
		processors[msg.stream]?.commitPendingChanges()
		logger.info { "[${msg.stream}]: Received schema message." }
		state.stateComments?.streamsInRun(listOf(msg.stream))
		val meta = msg.meta
		val tables = streamTableNames(meta)
		checkNoTableOfAnotherStream(msg.stream, tables, state)
		restoreDroppedTables(msg.stream, tables, state)
		tables.forEach { state.runTables[it] = msg.stream }
		if (state.consumeReplaceFor(meta.prop)) {
			logger.info { "[${meta.prop}]: dropping root and children tables" }
			dropStreamTablesQueries(meta).forEach { ch.runQuery(it) }
			state.refreshExistingTables(ch)
		}
		processors[msg.stream] = streamProcessorFactory(ch, meta, config, msg.cleanFirst, state.existingTables, msg.reader.cleaningColumnSlot)
		state.refreshExistingTables(ch)
		// The root table may have just been created or recreated (`--update-streams`, `clean_first`) without a comment.
		state.stateComments?.reload()
	}

	private fun checkNoTableOfAnotherStream(stream: String, tables: List<String>, state: ProcessingState) {
		tables.forEach { table ->
			val owner = state.runTables[table]
			check(owner == null || owner == stream) {
				"[$stream]: its table `$table` is already a table of stream [$owner] in this run: the two streams would write into the same table"
			}
		}
	}

	private fun handleState(
		msg: TargetMessage.State,
		processors: MutableMap<String, StreamProcessor>,
		state: ProcessingState,
		output: Writer,
		errSink: ErrorSink,
	) {
		logger.info { "Received state message. Commit pending changes..." }
		processors.values.forEach { it.commitPendingChanges() }
		// An insert closed in the background for inactivity may have failed while the target waited for this message,
		// or while the commit waited for it: its rows are lost, so this state must go nowhere. The run stops on that error.
		if (errSink.thrownOrNull() != null) return
		// After the commit, so that a comment never holds a bookmark whose rows are not in the table yet.
		val value = state.stateComments?.moveBookmarks(msg.value) ?: msg.value
		output.write(outMapper.writeValueAsString(value))
		output.write("\n")
		output.flush()
	}

	/** [schemaStreams] received a SCHEMA in the run: the run writes into their tables, which stay even when [msg] does not list them. */
	private fun handleActiveStreams(msg: TargetMessage.ActiveStreams, schemaStreams: Set<String>, state: ProcessingState) {
		(schemaStreams - msg.streams).takeIf { it.isNotEmpty() }?.let { unlisted ->
			logger.warn { "ACTIVE_STREAMS does not list ${unlisted.joinToString()}, which received a SCHEMA in this run: keeping their tables." }
		}
		val activeStreams = msg.streams + schemaStreams
		val obsoleteTables = ch.listTables().filterNot { table ->
			table.startsWith(TargetConnection.DROPPED_TABLE_PREFIX) ||
				table.startsWith(TargetConnection.ARCHIVED_TABLE_PREFIX) ||
				table in config.extraActiveTables ||
				activeStreams.any { isStreamTable(table, it, config.subtableSeparator) }
		}
		obsoleteTables.forEach { table ->
			ch.renameObsoleteTable(table)
			state.droppedTables += table
			state.stateComments?.tableRenamed(table)
		}
		if (obsoleteTables.isNotEmpty()) state.refreshExistingTables(ch)
	}

	/**
	 * Gives back their name to the [tables] of [stream] that ACTIVE_STREAMS renamed to `_dropped_` earlier in the run: the tap
	 * contradicts itself, and syncs the stream from its bookmark, which counts on the rows they hold.
	 */
	private fun restoreDroppedTables(stream: String, tables: List<String>, state: ProcessingState) {
		val dropped = tables.filter { it in state.droppedTables }
		if (dropped.isEmpty()) return
		logger.warn { "[$stream]: received a SCHEMA after ACTIVE_STREAMS renamed its tables as dropped in this run: renaming them back." }
		dropped.forEach { table ->
			ch.restoreDroppedTable(table)
			state.droppedTables -= table
			state.stateComments?.tableRestored(table)
		}
		state.refreshExistingTables(ch)
	}
}

private class ErrorSink {
	@Volatile
	private var thrown: Throwable? = null
	fun abort(err: Throwable) {
		thrown = err
		logger.error { err.message }
	}

	fun thrownOrNull(): Throwable? = thrown
}

private class ProcessingState(
	private val streamsToReplace: MutableList<String>,
	val existingTables: MutableList<String>,
	/** Null unless `state_comment_key` is set. */
	val stateComments: StateComments?,
) {
	/** Root and child tables of every SCHEMA message received, with their stream: the only tables whose deleted rows the run may reclaim. */
	val runTables: MutableMap<String, String> = linkedMapOf()

	/** Tables ACTIVE_STREAMS renamed to `_dropped_` in the run, and not back, under their former name. */
	val droppedTables: MutableSet<String> = hashSetOf()

	fun consumeReplaceFor(stream: String): Boolean =
		streamsToReplace.remove(stream)

	fun refreshExistingTables(ch: TargetConnection) {
		existingTables.clear()
		existingTables.addAll(ch.listTables())
	}
}

