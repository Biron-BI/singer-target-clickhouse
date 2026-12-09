package com.biron.singerTargetClickhouse

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jsonMapper
import com.fasterxml.jackson.module.kotlin.kotlinModule
import io.github.oshai.kotlinlogging.KotlinLogging

private val logger = KotlinLogging.logger {}

/**
 * Keeps the Singer bookmark of each stream of the run in the comment of its root table, under [key] (`state_comment_key`).
 *
 * The comment is a JSON object whose bookmark entry, `{"<key>": {"stream": "<stream>", "table": "<root table>", "bookmark":
 * <bookmark>}}`, is the one of the last pipeline that synced the stream. An entry only counts on the table it names: the
 * bookmark moves along with the table as long as it keeps its name (`EXCHANGE TABLES`, `RENAME` to another database,
 * `BACKUP`/`RESTORE`), goes away with it, and is set aside when the table is renamed or copied under another name.
 *
 * Only the comments of the streams of the run change: those that received a SCHEMA, or are listed in an ACTIVE_STREAMS
 * message. Each ends up with the bookmark of the last state under [key], or none, and without the bookmark entries of
 * other keys; its other keys are kept. Only `bookmarks.<stream>` entries whose root table exists leave the state: the
 * rest of it (other keys, bookmarks of streams without a table) is emitted as before, and the orchestrator keeps storing
 * it.
 */
internal class StateComments(
	private val ch: TargetConnection,
	private val key: String,
	private val subtableSeparator: String,
) {
	/** A table's comment: its JSON object when it is one, serialized once to compare it with the comment a state calls for. */
	private class Comment(val json: Map<String, Any?>?) {
		val serialized: String? by lazy(LazyThreadSafetyMode.NONE) { json?.let(mapper::writeValueAsString) }
	}

	/**
	 * Every MergeTree-family table of the database (the only ones the target creates), with what its comment holds.
	 * The database is the source of truth: reloaded whenever the target creates, drops or renames tables.
	 */
	private val tables = HashMap<String, Comment>()

	/** Root tables this run renamed to `_dropped_`, and not back: their stream left the source, so its bookmark leaves the state. */
	private val renamedTables = HashSet<String>()

	/** The streams of the run, with their root table name: the only ones whose comment the target changes. */
	private val runStreams = LinkedHashMap<String, String>()

	fun reload() {
		tables.clear()
		ch.runQuery(
			"SELECT name, comment FROM system.tables " +
				"WHERE database = ${sqlStringLiteral(ch.getDatabase())} AND engine LIKE '%MergeTree'",
		).data
			.forEach { row -> tables[row[0].toString()] = Comment(parseObject(row[1]?.toString().orEmpty())) }
	}

	fun tableRenamed(table: String) {
		tables.remove(table)
		renamedTables += table
	}

	/** [table], renamed to `_dropped_` earlier in the run, got its name back: the next [reload] brings back its comment. */
	fun tableRestored(table: String) {
		renamedTables -= table
	}

	/** [streams] received a SCHEMA, or are listed in an ACTIVE_STREAMS message: they are streams of the run. */
	fun streamsInRun(streams: Collection<String>) {
		streams.forEach { runStreams.getOrPut(it) { rootTableName(it) } }
	}

	/**
	 * Settles the comment of each stream of the run whose root table exists on the `bookmarks` of [state], and returns
	 * [state] without the bookmarks of the streams whose root table exists, in the run or not, or was renamed to
	 * `_dropped_`. A state that is not an object, or has no `bookmarks` object, is returned as it is, and changes no
	 * comment.
	 */
	fun moveBookmarks(state: Any?): Any? {
		val stateObject = state as? Map<*, *> ?: return state
		val bookmarks = stateObject[BOOKMARKS] as? Map<*, *> ?: return state
		runStreams.forEach { (stream, table) -> if (table in tables) settle(table, stream, bookmarks) }
		val kept = bookmarks.filterKeys { stream ->
			rootTableName(stream.toString()).let { it !in tables && it !in renamedTables }
		}
		return LinkedHashMap(stateObject).apply { put(BOOKMARKS, kept) }
	}

	/**
	 * Gives the comment of [table], root table of [stream], a single bookmark entry, under [key], holding the bookmark of
	 * [stream] in [bookmarks]; or none, when the tap dropped it (to sync the stream from scratch, for instance). The
	 * bookmark entries of other keys go away: the last pipeline that synced the stream owns its bookmark. The comment is
	 * rewritten only when it changes as a whole, so that a stale entry goes away even when the bookmark is unchanged.
	 */
	private fun settle(table: String, stream: String, bookmarks: Map<*, *>) {
		val current = tables.getValue(table)
		val hasBookmark = bookmarks.containsKey(stream)
		val json = LinkedHashMap(current.json.orEmpty())
		// Put first, so that the entry keeps its place in the comment.
		if (hasBookmark) json[key] = linkedMapOf(STREAM to stream, TABLE to table, BOOKMARK to bookmarks[stream])
		val removed = json.filter { (k, v) -> (k != key || !hasBookmark) && isBookmarkEntry(v) }.keys
		json.keys -= removed
		// A comment that is not a JSON object holds no bookmark entry: it is only replaced to write one.
		if (json.isEmpty() && current.json.isNullOrEmpty()) return
		val serialized = mapper.writeValueAsString(json)
		if (serialized == current.serialized) return

		if (key in removed) logger.info { "[$stream]: its bookmark left the state, removing it from the comment of `$table`" }
		(removed - key).takeIf { it.isNotEmpty() }?.let { others ->
			logger.info { "[$stream]: removing the bookmark entries of other keys ${others.joinToString()} from the comment of `$table`" }
		}
		if (hasBookmark && json[key] != current.json?.get(key)) logger.debug { "[$stream]: writing bookmark in the comment of `$table`" }
		ch.runQuery("ALTER TABLE `$table` MODIFY COMMENT ${sqlStringLiteral(if (json.isEmpty()) "" else serialized)}")
		tables[table] = Comment(json.takeIf { it.isNotEmpty() })
	}

	private fun rootTableName(stream: String): String =
		escapeIdentifier(stream, subtableSeparator).removeSurrounding("`")

	private fun parseObject(comment: String): Map<String, Any?>? =
		if (!comment.trimStart().startsWith("{")) null
		else runCatching { mapper.readValue(comment, Map::class.java) }.getOrNull()
			?.entries?.associateTo(LinkedHashMap()) { (k, v) -> k.toString() to v }

	companion object {
		const val BOOKMARKS = "bookmarks"
		private const val STREAM = "stream"
		private const val TABLE = "table"
		private const val BOOKMARK = "bookmark"
		private val mapper: ObjectMapper = jsonMapper { addModule(kotlinModule()) }

		/** A bookmark entry, under any key: an object with `stream`, `table` and `bookmark`. */
		private fun isBookmarkEntry(value: Any?): Boolean =
			value is Map<*, *> && value.containsKey(STREAM) && value.containsKey(TABLE) && value.containsKey(BOOKMARK)
	}
}
