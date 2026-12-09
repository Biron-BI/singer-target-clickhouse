package com.biron.singerTargetClickhouse

import io.kotest.core.spec.style.ShouldSpec
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.collections.shouldContainExactly
import io.kotest.matchers.collections.shouldContainExactlyInAnyOrder
import io.kotest.matchers.shouldBe
import io.mockk.every
import io.mockk.mockk

class StateCommentsTest : ShouldSpec({

	afterTest { checkAndClearAllMocks() }

	val key = "_singer_state"

	/** A connection whose database holds [comments] (table name to comment), editable between reloads. */
	class Database(vararg comments: Pair<String, String>) {
		val comments = linkedMapOf(*comments)
		lateinit var queries: RunQueryCapture
		val connection: TargetConnection = mockk<TargetConnection> {
			every { getDatabase() } returns "db"
		}.also { conn ->
			queries = conn.captureRunQueries { q ->
				if (q.startsWith("SELECT name, comment FROM system.tables")) {
					QueryResult(this.comments.map { (table, comment) -> listOf(table, comment) }, this.comments.size)
				} else QueryResult(emptyList(), 0)
			}
		}
		val alters: List<String> get() = queries.queries.filter { it.startsWith("ALTER") }
	}

	/** The comments of [db], with [runStreams] as the streams of the run. */
	fun stateComments(db: Database, vararg runStreams: String): StateComments =
		StateComments(db.connection, key, "__").apply {
			reload()
			streamsInRun(runStreams.toList())
		}

	/** A comment holding only the entry of [key], for [stream] on [table]. */
	fun stateComment(stream: String, bookmark: String, table: String = stream) =
		"""{"$key":{"stream":"$stream","table":"$table","bookmark":$bookmark}}"""

	fun alter(table: String, comment: String) = "ALTER TABLE `$table` MODIFY COMMENT '$comment'"

	should("move the bookmark of a stream of the run whose root table exists into that table's comment, and keep the rest of the state") {
		val db = Database("tickets" to "", "tickets__tags" to "")
		val state = mapOf(
			"bookmarks" to mapOf("tickets" to mapOf("since" to "2026-01-01"), "orders" to mapOf("since" to "2025-12-31")),
			"currently_syncing" to "tickets",
		)

		stateComments(db, "tickets", "orders").moveBookmarks(state) shouldBe mapOf(
			"bookmarks" to mapOf("orders" to mapOf("since" to "2025-12-31")),
			"currently_syncing" to "tickets",
		)
		db.alters shouldContainExactly listOf(
			"""ALTER TABLE `tickets` MODIFY COMMENT '{"_singer_state":{"stream":"tickets","table":"tickets","bookmark":{"since":"2026-01-01"}}}'""",
		)
		db.queries.queries.first() shouldBe
			"SELECT name, comment FROM system.tables WHERE database = 'db' AND engine LIKE '%MergeTree'"
	}

	should("drop from the state the bookmark of a stream outside the run whose root table exists, and leave its comment alone") {
		val db = Database(
			"tickets" to """{"_singer_state_other":{"stream":"tickets","table":"tickets","bookmark":1}}""",
			"orders" to stateComment("orders", "1"),
		)
		val comments = stateComments(db, "users")

		comments.moveBookmarks(mapOf("bookmarks" to mapOf("tickets" to 2, "users" to 3))) shouldBe mapOf("bookmarks" to mapOf("users" to 3))
		comments.moveBookmarks(mapOf("bookmarks" to emptyMap<String, Any>()))

		db.alters.shouldBeEmpty()
	}

	should("count as streams of the run those added at any time, once each") {
		val db = Database("tickets" to "", "orders" to "")
		val comments = stateComments(db)
		val state = mapOf("bookmarks" to mapOf("tickets" to 1, "orders" to 2))

		comments.moveBookmarks(state)
		comments.streamsInRun(listOf("tickets"))
		comments.moveBookmarks(state)
		comments.streamsInRun(listOf("orders", "tickets"))
		comments.moveBookmarks(state)

		db.alters shouldContainExactly listOf(alter("tickets", stateComment("tickets", "1")), alter("orders", stateComment("orders", "2")))
	}

	should("not rewrite a comment that already holds the bookmark") {
		val db = Database("tickets" to stateComment("tickets", """{"since":"2026-01-01"}"""), "orders" to "")
		val comments = stateComments(db, "tickets", "orders")
		val ordersAt = { day: String -> mapOf("bookmarks" to mapOf("tickets" to mapOf("since" to "2026-01-01"), "orders" to day)) }

		comments.moveBookmarks(ordersAt("2026-01-01"))
		comments.moveBookmarks(ordersAt("2026-01-01"))
		comments.moveBookmarks(ordersAt("2026-01-02"))

		db.alters shouldContainExactly listOf(
			alter("orders", stateComment("orders", "\"2026-01-01\"")),
			alter("orders", stateComment("orders", "\"2026-01-02\"")),
		)
	}

	should("remove the bookmark entries of other keys, even when the bookmark is unchanged, and keep the other keys in place") {
		val db = Database(
			"tickets" to """{"note":"x","$key":{"stream":"tickets","table":"tickets","bookmark":1},"_singer_state_other":{"stream":"tickets","table":"tickets","bookmark":0},"other_key":{"stream":"tickets","bookmark":0}}""",
			"orders" to """{"_singer_state_other":{"stream":"orders","table":"orders_old","bookmark":0},"note":"y"}""",
		)
		val comments = stateComments(db, "tickets", "orders")
		val state = mapOf("bookmarks" to mapOf("tickets" to 1, "orders" to 2))

		comments.moveBookmarks(state)
		comments.moveBookmarks(state)

		db.alters shouldContainExactly listOf(
			alter("tickets", """{"note":"x","$key":{"stream":"tickets","table":"tickets","bookmark":1},"other_key":{"stream":"tickets","bookmark":0}}"""),
			alter("orders", """{"note":"y","$key":{"stream":"orders","table":"orders","bookmark":2}}"""),
		)
	}

	should("replace a comment that is not a JSON object to write a bookmark into it, and leave it alone otherwise") {
		val db = Database("tickets" to "written by hand", "orders" to "written by hand", "users" to "{}")

		stateComments(db, "tickets", "orders", "users").moveBookmarks(mapOf("bookmarks" to mapOf("tickets" to 1)))

		db.alters shouldContainExactly listOf(alter("tickets", stateComment("tickets", "1")))
	}

	should("rewrite the entry of a table that names another table") {
		val db = Database("tickets" to stateComment("tickets", "1", table = "tickets_old"))

		stateComments(db, "tickets").moveBookmarks(mapOf("bookmarks" to mapOf("tickets" to 1)))

		db.alters shouldContainExactly listOf(alter("tickets", stateComment("tickets", "1")))
	}

	should("rewrite an unchanged bookmark once a reload shows the table lost its comment") {
		val db = Database("tickets" to "")
		val comments = stateComments(db, "tickets")
		val state = mapOf("bookmarks" to mapOf("tickets" to 1))

		comments.moveBookmarks(state)
		db.comments["tickets"] = "" // the table was dropped and recreated
		comments.reload()
		comments.moveBookmarks(state)

		db.alters.size shouldBe 2
	}

	should("remove the bookmark entries of the streams of the run whose bookmark left the state, and leave alone the other tables") {
		val db = Database(
			"tickets" to stateComment("tickets", "1"),
			"orders" to """{"other_key":{"stream":"orders","bookmark":1},"_singer_state":{"stream":"orders","table":"orders","bookmark":2}}""",
			"legacy" to """{"_singer_state":{"stream":"legacy","table":"legacy","bookmark":3},"_singer_state_other":{"stream":"legacy","table":"legacy","bookmark":4}}""",
			"legacy_bak" to stateComment("legacy", "0"),
			"_dropped_old" to stateComment("old", "0"),
			"broken" to """{"_singer_state":"no stream"}""",
			"products" to stateComment("products", "4"),
		)
		val comments = stateComments(db, "tickets", "orders", "legacy", "old", "broken")
		val state = mapOf("bookmarks" to mapOf("tickets" to 1))

		comments.moveBookmarks(state) shouldBe mapOf("bookmarks" to emptyMap<String, Any>())
		comments.moveBookmarks(state)

		db.alters shouldContainExactlyInAnyOrder listOf(
			alter("orders", """{"other_key":{"stream":"orders","bookmark":1}}"""),
			alter("legacy", ""),
		)

		comments.moveBookmarks(mapOf("bookmarks" to mapOf("tickets" to 1, "orders" to 5)))

		db.alters.last() shouldBe
			"""ALTER TABLE `orders` MODIFY COMMENT '{"other_key":{"stream":"orders","bookmark":1},"_singer_state":{"stream":"orders","table":"orders","bookmark":5}}'"""
	}

	should("drop from the state the bookmark of a table renamed as dropped") {
		val db = Database("legacy" to stateComment("legacy", "1"))
		val comments = stateComments(db, "legacy")

		comments.tableRenamed("legacy")

		comments.moveBookmarks(mapOf("bookmarks" to mapOf("legacy" to 1, "orders" to 2))) shouldBe
			mapOf("bookmarks" to mapOf("orders" to 2))
		db.alters.shouldBeEmpty()
	}

	should("settle the bookmark of a table renamed as dropped then back, from its comment") {
		val db = Database("legacy" to stateComment("legacy", "1"))
		val comments = stateComments(db, "legacy")
		comments.tableRenamed("legacy")

		comments.tableRestored("legacy")
		comments.reload()

		comments.moveBookmarks(mapOf("bookmarks" to mapOf("legacy" to 2))) shouldBe mapOf("bookmarks" to emptyMap<String, Any>())
		db.alters shouldContainExactly listOf(alter("legacy", stateComment("legacy", "2")))
	}

	should("find the root table of a stream whose name is too long for a table name") {
		val stream = "a_very_long_stream_name_that_goes_well_beyond_the_sixty_four_characters"
		val table = escapeIdentifier(stream).removeSurrounding("`")
		val db = Database(table to "")

		stateComments(db, stream).moveBookmarks(mapOf("bookmarks" to mapOf(stream to 1))) shouldBe mapOf("bookmarks" to emptyMap<String, Any>())
		db.alters shouldContainExactly listOf(alter(table, stateComment(stream, "1", table = table)))
	}

	should("return as it is a state that is not an object, or has no bookmarks object, and change no comment") {
		val db = Database("tickets" to stateComment("tickets", "1"))
		val comments = stateComments(db, "tickets")

		listOf(
			null,
			"tickets",
			mapOf("currently_syncing" to "tickets"),
			mapOf("bookmarks" to "tickets"),
		).forEach { comments.moveBookmarks(it) shouldBe it }
		db.alters.shouldBeEmpty()
	}
})
