package com.biron.singerTargetClickhouse

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.fasterxml.jackson.core.JsonParseException
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.ShouldSpec
import io.kotest.datatest.withData
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.kotest.matchers.types.shouldBeInstanceOf
import org.slf4j.LoggerFactory

class TargetMessageTest : ShouldSpec({
	fun aUnderTest(translateValues: Boolean = false): TargetMessageParser =
		TargetMessageParser(subtableSeparator = "__", translateValues = translateValues)

	fun TargetMessageParser.readSingle(line: String): TargetMessage? =
		createParser(line.byteInputStream()).use { readNext(it) }

	val userSchemaLine =
		"""{"type":"SCHEMA","stream":"users","schema":{"type":["null","object"],"properties":{"id":{"type":"integer"},"name":{"type":"string"}}},"key_properties":["id"]}"""

	val petsSchemaLine =
		"""{"type":"SCHEMA","stream":"pets","schema":{"type":["null","object"],"properties":{"id":{"type":"integer"},"name":{"type":"string"}}},"key_properties":["id"]}"""

	fun captureWarns(loggerName: String, block: () -> Unit): List<String> {
		val logbackLogger = LoggerFactory.getLogger(loggerName) as Logger
		val appender = ListAppender<ILoggingEvent>().apply { start() }
		logbackLogger.addAppender(appender)
		try {
			block()
		} finally {
			logbackLogger.detachAppender(appender)
		}
		return appender.list.filter { it.level == Level.WARN }.map { it.formattedMessage }
	}

	should("parses SCHEMA message with minimal fields") {
		val msg = aUnderTest().readSingle(
			"""{"type":"SCHEMA","stream":"users","schema":{"type":["null","object"],"properties":{"id":{"type":"integer"}}},"key_properties":["id"]}"""
		).shouldBeInstanceOf<TargetMessage.Schema>()

		msg.stream shouldBe "users"
		msg.keyProperties shouldBe listOf("id")
		msg.cleanFirst shouldBe false
		msg.cleaningColumn shouldBe null
		msg.allKeyProperties shouldBe SchemaKeyProperties.empty
		msg.schema.type shouldBe listOf("null", "object")
		msg.schema.properties?.keys shouldBe setOf("id")
	}

	should("parses SCHEMA message with clean_first, cleaning_column, all_key_properties") {
		val msg = aUnderTest().readSingle(
			"""{"type":"SCHEMA","stream":"users",
			   "schema":{"type":"object","properties":{"id":{"type":"integer"},"deleted_at":{"type":"string"}}},
			   "key_properties":["id"],
			   "clean_first":true,"cleaning_column":"deleted_at",
			   "all_key_properties":{"props":["id"],"children":{"audits":{"props":["a"],"children":{}}}}}"""
		).shouldBeInstanceOf<TargetMessage.Schema>()

		msg.cleanFirst shouldBe true
		msg.cleaningColumn shouldBe "deleted_at"
		msg.allKeyProperties shouldBe SchemaKeyProperties(
			props = listOf("id"),
			children = mapOf("audits" to SchemaKeyProperties(props = listOf("a"), children = emptyMap())),
		)
	}

	should("parses RECORD message using the registered stream reader") {
		val underTest = aUnderTest(translateValues = true)
		underTest.readSingle(userSchemaLine)  // registers the reader for "users"

		val msg = underTest.readSingle(
			"""{"type":"RECORD","stream":"users","record":{"id":7,"name":"bob"}}"""
		).shouldBeInstanceOf<TargetMessage.Record>()

		msg.stream shouldBe "users"
		// Layout: [id (current PK), name (simple column)]
		msg.row.toList() shouldBe listOf(7L, "bob")
	}

	should("parses DELETED_RECORD message (PK-only body)") {
		val underTest = aUnderTest(translateValues = true)
		underTest.readSingle(userSchemaLine)

		val msg = underTest.readSingle(
			"""{"type":"DELETED_RECORD","stream":"users","record":{"id":9}}"""
		).shouldBeInstanceOf<TargetMessage.DeletedRecord>()

		msg.stream shouldBe "users"
		// Non-PK slots are left null — see TargetMessage.DeletedRecord kdoc.
		msg.row.toList() shouldBe listOf(9L, null)
	}

	should("parses STATE message preserving value tree") {
		val msg = aUnderTest().readSingle(
			"""{"type":"STATE","value":{"bookmarks":{"a":"b"}}}"""
		).shouldBeInstanceOf<TargetMessage.State>()

		msg.value shouldBe mapOf("bookmarks" to mapOf("a" to "b"))
	}

	should("parses ACTIVE_STREAMS message") {
		val msg = aUnderTest().readSingle(
			"""{"type":"ACTIVE_STREAMS","streams":["a","b"]}"""
		).shouldBeInstanceOf<TargetMessage.ActiveStreams>()

		msg.streams shouldBe listOf("a", "b")
	}

	should("returns Unknown for unrecognized type") {
		aUnderTest().readSingle("""{"type":"MYSTERY","x":1}""")
			.shouldBeInstanceOf<TargetMessage.Unknown>()
	}

	should("throws on malformed json") {
		shouldThrow<JsonParseException> {
			aUnderTest().readSingle("""not-json""")
		}
	}

	should("returns null on blank input (EOF)") {
		aUnderTest().readSingle("   ") shouldBe null
	}

	should("treats top-level arrays as Unknown") {
		aUnderTest().readSingle("[1,2,3]")
			.shouldBeInstanceOf<TargetMessage.Unknown>()
			.raw shouldBe "<non-object top-level token: START_ARRAY>"
	}

	should("treats top-level scalars as Unknown") {
		aUnderTest().readSingle("42")
			.shouldBeInstanceOf<TargetMessage.Unknown>()
	}

	should("returns Unknown when type field is missing") {
		aUnderTest().readSingle("""{"foo":"bar"}""")
			.shouldBeInstanceOf<TargetMessage.Unknown>()
			.type shouldBe "UNKNOWN"
	}

	should("STATE without value field carries null") {
		val msg = aUnderTest().readSingle("""{"type":"STATE"}""")
			.shouldBeInstanceOf<TargetMessage.State>()
		msg.value shouldBe null
	}

	should("STATE with explicit null value preserves the null") {
		val msg = aUnderTest().readSingle("""{"type":"STATE","value":null}""")
			.shouldBeInstanceOf<TargetMessage.State>()
		msg.value shouldBe null
	}

	should("ACTIVE_STREAMS with an empty streams array lists no stream") {
		aUnderTest().readSingle("""{"type":"ACTIVE_STREAMS","streams":[]}""")
			.shouldBeInstanceOf<TargetMessage.ActiveStreams>()
			.streams shouldBe emptySet()
	}

	context("rejects an ACTIVE_STREAMS message without a streams array of strings") {
		withData(
			mapOf(
				"missing" to """{"type":"ACTIVE_STREAMS"}""",
				"null" to """{"type":"ACTIVE_STREAMS","streams":null}""",
				"a string" to """{"type":"ACTIVE_STREAMS","streams":"oops"}""",
				"an object" to """{"type":"ACTIVE_STREAMS","streams":{"tickets":true}}""",
				"a number item" to """{"type":"ACTIVE_STREAMS","streams":["tickets",1]}""",
				"a null item" to """{"type":"ACTIVE_STREAMS","streams":["tickets",null]}""",
				"an array item" to """{"type":"ACTIVE_STREAMS","streams":["tickets",["orders"]]}""",
			),
		) { line ->
			shouldThrow<IllegalStateException> {
				aUnderTest().readSingle(line)
			}.message shouldContain "requires a [streams] array of strings"
		}
	}

	should("rejects a SCHEMA whose stream name contains the subtable separator") {
		shouldThrow<IllegalStateException> {
			aUnderTest().readSingle("""{"type":"SCHEMA","stream":"foo__bar","schema":{"type":"object","properties":{"id":{"type":"integer"}}},"key_properties":["id"]}""")
		}.message shouldContain "stream name [foo__bar] containing the subtable separator [__]"
	}

	should("SCHEMA without schema field still produces a Schema with empty schema") {
		val msg = aUnderTest().readSingle("""{"type":"SCHEMA","stream":"u","key_properties":[]}""")
			.shouldBeInstanceOf<TargetMessage.Schema>()
		msg.stream shouldBe "u"
		msg.schema.type shouldBe emptyList()
	}

	should("SCHEMA with non-array key_properties treats them as empty") {
		val msg = aUnderTest().readSingle(
			"""{"type":"SCHEMA","stream":"u","schema":{"type":["object"],"properties":{"id":{"type":"integer"}}},"key_properties":"id"}"""
		).shouldBeInstanceOf<TargetMessage.Schema>()
		msg.keyProperties shouldBe emptyList()
	}

	should("SCHEMA with non-map all_key_properties falls back to empty") {
		val msg = aUnderTest().readSingle(
			"""{"type":"SCHEMA","stream":"u","schema":{"type":["object"],"properties":{"id":{"type":"integer"}}},"key_properties":["id"],"all_key_properties":42}"""
		).shouldBeInstanceOf<TargetMessage.Schema>()
		msg.allKeyProperties shouldBe SchemaKeyProperties.empty
	}

	context("partition_by") {
		fun schemaLine(partitionBy: String) =
			"""{"type":"SCHEMA","stream":"events",
			   "schema":{"type":["object"],"properties":{"id":{"type":"string"},
			     "day":{"type":["null","string"],"format":"date"},
			     "occurred_at":{"type":["null","string"],"format":"date-time"},
			     "attributes":{"type":["null","object"],"properties":{"timestamp":{"type":["null","integer"]}}}}},
			   "key_properties":["id"],"partition_by":$partitionBy}"""

		context("parses partition_by and resolves it on the root meta") {
			withData(
				mapOf(
					"timestamp" to (
							"""{"property":["attributes","timestamp"],"type":"timestamp","converter":"YYYYMM"}""" to
									"toYYYYMM(toDateTime(`attributes__timestamp`, 'UTC'))"
							),
					"date" to ("""{"property":["day"],"type":"date","converter":"YYYY"}""" to "toYear(`day`)"),
					"date-time" to ("""{"property":["occurred_at"],"type":"date-time","converter":"YYYYMM"}""" to "toYYYYMM(`occurred_at`)"),
				),
			) { (partitionBy, expectedExpression) ->
				val msg = aUnderTest().readSingle(schemaLine(partitionBy)).shouldBeInstanceOf<TargetMessage.Schema>()

				msg.meta.partitionBy?.expression shouldBe expectedExpression
			}
		}

		should("reads a null partition_by as no partitioning") {
			val msg = aUnderTest().readSingle(schemaLine("null")).shouldBeInstanceOf<TargetMessage.Schema>()
			msg.meta.partitionBy shouldBe null
		}

		context("rejects an invalid partition_by") {
			withData(
				mapOf(
					"not an object" to ("\"attributes.timestamp\"" to "expected an object"),
					"property as a string" to (
							"""{"property":"attributes.timestamp","type":"timestamp","converter":"YYYYMM"}""" to
									"property must be a non-empty array of strings"
							),
					"empty property" to ("""{"property":[],"type":"timestamp","converter":"YYYYMM"}""" to "property must be"),
					"unknown type" to (
							"""{"property":["attributes","timestamp"],"type":"datetime","converter":"YYYYMM"}""" to
									"type must be one of [timestamp, date, date-time]"
							),
					"unknown converter" to (
							"""{"property":["attributes","timestamp"],"type":"timestamp","converter":"YYYYMMDD"}""" to
									"converter must be one of [YYYYMM, YYYY]"
							),
				),
			) { (partitionBy, expectedMessage) ->
				shouldThrow<IllegalStateException> {
					aUnderTest().readSingle(schemaLine(partitionBy))
				}.message.shouldContain("[events]: invalid partition_by").shouldContain(expectedMessage)
			}
		}
	}

	should("SCHEMA with cleaning_column=null reads the null") {
		val msg = aUnderTest().readSingle(
			"""{"type":"SCHEMA","stream":"u","schema":{"type":["object"],"properties":{"id":{"type":"integer"}}},"key_properties":["id"],"cleaning_column":null}"""
		).shouldBeInstanceOf<TargetMessage.Schema>()
		msg.cleaningColumn shouldBe null
	}

	should("RECORD before SCHEMA throws an error referencing the stream name") {
		shouldThrow<IllegalStateException> {
			aUnderTest().readSingle("""{"type":"RECORD","stream":"orphans","record":{"id":1}}""")
		}.message shouldContain "before Schema is defined for stream=orphans"
	}

	should("DELETED_RECORD before SCHEMA throws") {
		shouldThrow<IllegalStateException> {
			aUnderTest().readSingle("""{"type":"DELETED_RECORD","stream":"orphans","record":{"id":1}}""")
		}.message shouldContain "DELETED_RECORD received before Schema"
	}

	should("RECORD without stream field rejects message construction") {
		val underTest = aUnderTest()
		underTest.readSingle(userSchemaLine)
		shouldThrow<IllegalStateException> {
			underTest.readSingle("""{"type":"RECORD","record":{"id":1}}""")
		}.message shouldContain "requires a [stream] field"
	}

	should("RECORD message with no 'record' field at all reports the missing record") {
		val underTest = aUnderTest()
		underTest.readSingle(userSchemaLine)
		shouldThrow<IllegalStateException> {
			underTest.readSingle("""{"type":"RECORD","stream":"users"}""")
		}.message shouldContain "missing 'record' field"
	}

	should("buffers RECORD body when 'record' is emitted before 'type' and 'stream'") {
		val underTest = aUnderTest(translateValues = true)
		underTest.readSingle(userSchemaLine)

		val msg = underTest.readSingle(
			"""{"record":{"id":7,"name":"bob"},"stream":"users","type":"RECORD"}"""
		).shouldBeInstanceOf<TargetMessage.Record>()

		msg.stream shouldBe "users"
		msg.row.toList() shouldBe listOf(7L, "bob")
	}

	should("buffers RECORD body when 'record' is emitted before 'type'") {
		val underTest = aUnderTest(translateValues = true)
		underTest.readSingle(userSchemaLine)

		val msg = underTest.readSingle(
			"""{"stream":"users","record":{"id":7,"name":"bob"},"type":"RECORD"}"""
		).shouldBeInstanceOf<TargetMessage.Record>()

		msg.row.toList() shouldBe listOf(7L, "bob")
	}

	should("buffers RECORD body when 'record' is emitted before 'stream'") {
		val underTest = aUnderTest(translateValues = true)
		underTest.readSingle(userSchemaLine)

		val msg = underTest.readSingle(
			"""{"type":"RECORD","record":{"id":7,"name":"bob"},"stream":"users"}"""
		).shouldBeInstanceOf<TargetMessage.Record>()

		msg.row.toList() shouldBe listOf(7L, "bob")
	}

	should("buffers DELETED_RECORD body when 'record' is emitted before 'type' and 'stream'") {
		val underTest = aUnderTest(translateValues = true)
		underTest.readSingle(userSchemaLine)

		val msg = underTest.readSingle(
			"""{"record":{"id":9},"stream":"users","type":"DELETED_RECORD"}"""
		).shouldBeInstanceOf<TargetMessage.DeletedRecord>()

		msg.row.toList() shouldBe listOf(9L, null)
	}

	should("buffered RECORD without prior SCHEMA throws the schema-missing error") {
		shouldThrow<IllegalStateException> {
			aUnderTest().readSingle("""{"record":{"id":1},"type":"RECORD","stream":"orphans"}""")
		}.message shouldContain "before Schema is defined for stream=orphans"
	}

	should("STATE with 'record' emitted before 'type' still ignores the record body") {
		val msg = aUnderTest().readSingle(
			"""{"record":{"id":1},"type":"STATE","value":{"bookmark":"x"}}"""
		).shouldBeInstanceOf<TargetMessage.State>()
		msg.value shouldBe mapOf("bookmark" to "x")
	}

	should("logs one WARN per stream when records arrive 'record'-before-required-fields") {
		val warns = captureWarns("com.biron.singerTargetClickhouse") {
			val underTest = aUnderTest(translateValues = true)
			underTest.readSingle(userSchemaLine) // SCHEMA for stream=users
			underTest.readSingle(petsSchemaLine) // SCHEMA for stream=pets

			// Two out-of-order RECORDs for stream=users → one WARN.
			underTest.readSingle("""{"record":{"id":1,"name":"a"},"stream":"users","type":"RECORD"}""")
			underTest.readSingle("""{"record":{"id":2,"name":"b"},"stream":"users","type":"RECORD"}""")
			// One out-of-order RECORD for stream=pets → one WARN.
			underTest.readSingle("""{"record":{"id":99,"name":"rex"},"stream":"pets","type":"RECORD"}""")
			// In-order RECORD for stream=users → no WARN.
			underTest.readSingle("""{"type":"RECORD","stream":"users","record":{"id":3,"name":"c"}}""")
		}

		warns shouldHaveSize 2
		warns[0].shouldContain("stream=users").shouldContain("buffering")
		warns[1] shouldContain "stream=pets"
	}

	should("SCHEMA without stream field rejects message construction") {
		shouldThrow<IllegalStateException> {
			aUnderTest().readSingle("""{"type":"SCHEMA","schema":{"type":["object"]}}""")
		}.message shouldContain "requires a [stream] field"
	}

	should("non-record message that carries a record field is ignored on the record body") {
		val msg = aUnderTest().readSingle(
			"""{"type":"STATE","record":{"id":1},"value":{"bookmark":"x"}}"""
		).shouldBeInstanceOf<TargetMessage.State>()
		msg.value shouldBe mapOf("bookmark" to "x")
	}

	should("ignores unknown envelope fields") {
		val msg = aUnderTest().readSingle(
			"""{"type":"STATE","value":{"a":1},"unknown_field":{"x":[1,2,3]}}"""
		).shouldBeInstanceOf<TargetMessage.State>()
		msg.value shouldBe mapOf("a" to 1)
	}

	should("parses nested all_key_properties recursively") {
		val msg = aUnderTest().readSingle(
			"""{"type":"SCHEMA","stream":"u",
			   "schema":{"type":["object"],"properties":{"id":{"type":"integer"}}},
			   "key_properties":["id"],
			   "all_key_properties":{"props":["id"],"children":{"a":{"props":["x"],"children":{"b":{"props":[],"children":{}}}}}}}"""
		).shouldBeInstanceOf<TargetMessage.Schema>()

		val a = msg.allKeyProperties.children.getValue("a")
		a.props shouldBe listOf("x")
		val b = a.children.getValue("b")
		b.props shouldBe emptyList()
		b.children shouldBe emptyMap()
	}

	should("accepts RECORD with a string field larger than Jackson's default 20MB StreamReadConstraints limit") {
		val underTest = aUnderTest(translateValues = true)
		underTest.readSingle(userSchemaLine)

		// Default Jackson StreamReadConstraints.maxStringLength is 20_000_000; go just past it.
		val bigString = "a".repeat(20_000_500)
		val msg = underTest.readSingle(
			"""{"type":"RECORD","stream":"users","record":{"id":1,"name":"$bigString"}}"""
		).shouldBeInstanceOf<TargetMessage.Record>()

		(msg.row[1] as String).length shouldBe bigString.length
	}

	should("re-registers the StreamReader on a second SCHEMA for the same stream") {
		val underTest = aUnderTest(translateValues = true)
		underTest.readSingle(userSchemaLine)
		// new SCHEMA: rename `name`→`label`. RECORDs must use the new layout.
		underTest.readSingle(
			"""{"type":"SCHEMA","stream":"users","schema":{"type":["object"],"properties":{"id":{"type":"integer"},"label":{"type":"string"}}},"key_properties":["id"]}"""
		)
		val r = underTest.readSingle("""{"type":"RECORD","stream":"users","record":{"id":1,"label":"hi"}}""")
			.shouldBeInstanceOf<TargetMessage.Record>()
		r.row.toList() shouldBe listOf(1L, "hi")
	}
})
