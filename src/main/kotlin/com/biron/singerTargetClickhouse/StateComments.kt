package com.biron.singerTargetClickhouse

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jsonMapper
import com.fasterxml.jackson.module.kotlin.kotlinModule
import io.github.oshai.kotlinlogging.KotlinLogging

private val logger = KotlinLogging.logger {}

/**
 * Keeps each stream's Singer bookmark in the comment of its root table, under [key] (`state_comment_key`).
 *
 * The comment is a JSON object with one entry per key,
 * `{"<key>": {"stream": "<stream>", "table": "<root table>", "bookmark": <bookmark>}}`. An entry only counts on the
 * table it names: the bookmark moves along with the table as long as it keeps its name (`EXCHANGE TABLES`, `RENAME` to
 * another database, `BACKUP`/`RESTORE`), goes away with it, and is set aside when the table is renamed or copied under
 * another name. The entries of other keys are kept as they are.
 *
 * Only `bookmarks.<stream>` entries whose root table exists leave the state: the rest of it (other keys, bookmarks
 * of streams without a table) is emitted as before, and the orchestrator keeps storing it. A bookmark the tap drops
 * from its state leaves the comment too.
 */
internal class StateComments(
	private val ch: TargetConnection,
	private val key: String,
	private val subtableSeparator: String,
) {
	/**
	 * A table's comment: its JSON object and the serialized entry under [key], when it has them, and the entry's stream
	 * when the entry names this very table, the only case where it counts.
	 */
	private class Comment(val json: Map<String, Any?>?, val entry: String?, val liveStream: String?)

	/**
	 * Every MergeTree-family table of the database (the only ones the target creates), with what its comment holds.
	 * The database is the source of truth: reloaded whenever the target creates, drops or renames tables.
	 */
	private val tables = HashMap<String, Comment>()

	/** Root tables this run renamed to `_dropped_`: their stream left the source, so its bookmark leaves the state. */
	private val renamedTables = HashSet<String>()

	fun reload() {
		tables.clear()
		ch.runQuery(
			"SELECT name, comment FROM system.tables " +
				"WHERE database = ${sqlStringLiteral(ch.getDatabase())} AND engine LIKE '%MergeTree'",
		).data
			.forEach { row ->
				val table = row[0].toString()
				val json = parseObject(row[1]?.toString().orEmpty())
				val entry = json?.get(key)
				val liveStream = (entry as? Map<*, *>)?.takeIf { it[TABLE] == table }?.get(STREAM) as? String
				tables[table] = Comment(json, entry?.let(mapper::writeValueAsString), liveStream)
			}
	}

	fun tableRenamed(table: String) {
		tables.remove(table)
		renamedTables += table
	}

	/**
	 * Writes each `bookmarks.<stream>` of [state] whose root table exists into that table's comment, unless it already
	 * holds it, removes from the comments the entries of the streams that `bookmarks` no longer holds, and returns
	 * [state] without the bookmarks written. A state that is not an object, or has no `bookmarks` object, is returned
	 * as it is, and changes no comment.
	 */
	fun moveBookmarks(state: Any?): Any? {
		val stateObject = state as? Map<*, *> ?: return state
		val bookmarks = stateObject[BOOKMARKS] as? Map<*, *> ?: return state
		val kept = LinkedHashMap<Any?, Any?>()
		bookmarks.forEach { (stream, bookmark) ->
			val table = rootTableName(stream.toString())
			when {
				table in tables -> writeIfChanged(table, stream.toString(), bookmark)
				table in renamedTables -> Unit
				else -> kept[stream] = bookmark
			}
		}
		removeEntriesNotIn(bookmarks.keys.mapTo(HashSet()) { it.toString() })
		return LinkedHashMap(stateObject).apply { put(BOOKMARKS, kept) }
	}

	/**
	 * The tap dropped the bookmarks of the streams left out of [streams] (to sync them from scratch, for instance): their
	 * entries leave the comments, so that the comments always hold the bookmarks of the last state, as the
	 * orchestrator's state table did. An entry set aside on a table renamed or copied under another name stays.
	 */
	private fun removeEntriesNotIn(streams: Set<String>) {
		tables.filterValues { it.liveStream != null && it.liveStream !in streams }.forEach { (table, comment) ->
			val json = LinkedHashMap(comment.json.orEmpty()).apply { remove(key) }
			logger.info { "[${comment.liveStream}]: its bookmark left the state, removing it from the comment of `$table`" }
			ch.runQuery("ALTER TABLE `$table` MODIFY COMMENT ${sqlStringLiteral(if (json.isEmpty()) "" else mapper.writeValueAsString(json))}")
			tables[table] = Comment(json.takeIf { it.isNotEmpty() }, null, null)
		}
	}

	private fun writeIfChanged(table: String, stream: String, bookmark: Any?) {
		val current = tables.getValue(table)
		val entry = linkedMapOf(STREAM to stream, TABLE to table, "bookmark" to bookmark)
		val serializedEntry = mapper.writeValueAsString(entry)
		if (serializedEntry == current.entry) return

		val json = LinkedHashMap(current.json.orEmpty()).apply { put(key, entry) }
		logger.debug { "[$stream]: writing bookmark in the comment of `$table`" }
		ch.runQuery("ALTER TABLE `$table` MODIFY COMMENT ${sqlStringLiteral(mapper.writeValueAsString(json))}")
		tables[table] = Comment(json, serializedEntry, stream)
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
		private val mapper: ObjectMapper = jsonMapper { addModule(kotlinModule()) }
	}
}
