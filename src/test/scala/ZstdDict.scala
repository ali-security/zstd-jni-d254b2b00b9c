package com.github.luben.zstd

import org.scalatest.flatspec.AnyFlatSpec

import java.io._
import java.nio._
import scala.io._
import scala.util.Using

class ZstdDictSpec extends AnyFlatSpec {

  def source = Source.fromFile("src/test/resources/xml")(Codec.ISO8859).map{_.toByte}

  def train(legacy: Boolean, sampleSize: Int): Array[Byte] = {
    val src = source.sliding(1024, 1024).take(sampleSize).map(_.toArray)
    val trainer = new ZstdDictTrainer(1024 * sampleSize, 32 * sampleSize)
    for (sample <- src) {
      trainer.addSample(sample)
    }
    val dict = trainer.trainSamples(legacy)
    assert(Zstd.getDictIdFromDict(dict) != 0)
    dict
  }

  def wrapInDirectByteBuffer(array: Array[Byte]): ByteBuffer = {
    //use a slightly oversized buffer and a nonzero offset to test we use the position/limit too
    val bb = ByteBuffer.allocateDirect(array.length + 13);
    bb.limit(bb.capacity())
    bb.position(7)
    bb.limit(bb.position() + array.length)
    bb.put(array)
    bb.flip()
    bb
  }

  def readFully(is: InputStream): Array[Byte] = {
    val os  = new ByteArrayOutputStream()
    val buf = new Array[Byte](16 * 1024)
    var n   = is.read(buf)
    while (n >= 0) {
      os.write(buf, 0, n)
      n = is.read(buf)
    }
    os.toByteArray
  }

  /**
   * Runs `action` on another thread and waits until that thread either blocks to enter
   * a monitor or completes, recording which of the two happened in `stateWhileRunning`.
   */
  class ConcurrentCall(action: () => Unit) {
    @volatile var error: Throwable = null
    private val thread = new Thread(new Runnable {
      override def run(): Unit = {
        try action() catch { case t: Throwable => error = t }
      }
    })
    thread.setDaemon(true)
    thread.start()

    val stateWhileRunning: Thread.State = {
      val deadline = System.nanoTime() + 10L * 1000 * 1000 * 1000
      var state = thread.getState
      while (state != Thread.State.BLOCKED && state != Thread.State.TERMINATED && System.nanoTime() < deadline) {
        Thread.sleep(1)
        state = thread.getState
      }
      state
    }

    def join(): Unit = {
      thread.join(10000)
      assert(!thread.isAlive)
    }
  }

  "Zstd" should "report error when failing to make a dict" in {
    val src = source.sliding(28, 28).take(4).map(_.toArray)
    val trainer = new ZstdDictTrainer(1024 * 1024, 32 * 1024)
    for (sample <- src) {
      trainer.addSample(sample)
    }
    intercept[com.github.luben.zstd.ZstdException] {
      trainer.trainSamples(false)
    }
  }

  val input = source.toArray
  val legacyS = List(true, false)
  val levels = List(1)
  for {
       legacy <- legacyS
       dict = train(legacy, 1024)
       dict2 = train(legacy, 512)
       dictInDirectByteBuffer = wrapInDirectByteBuffer(dict)
       level <- levels
  } {

    "Zstd" should s"round-trip compression/decompression with dict at level $level with legacy $legacy" in {
      val compressed = Zstd.compressUsingDict(input, dict, level)
      val decompressed = Zstd.decompress(compressed, dict, input.length)
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"round-trip compression/decompression ByteBuffers with dict at level $level with legacy $legacy" in {
      val size = input.length
      val inBuf = ByteBuffer.allocateDirect(size)
      inBuf.put(input)
      inBuf.flip()
      val compressed = ByteBuffer.allocateDirect(Zstd.compressBound(size).toInt);
      Zstd.compress(compressed, inBuf, dict, level)
      compressed.flip()
      val decompressed = ByteBuffer.allocateDirect(size)
      Zstd.decompress(decompressed, compressed, dict)
      decompressed.flip()
      val out = new Array[Byte](decompressed.remaining)
      decompressed.get(out)
      assert(input.toSeq == out.toSeq)
    }

    it should s"round-trip compression/decompression with fast dict at level $level with legacy $legacy" in {
      val size = input.length
      val cdict = new ZstdDictCompress(dict, level)
      val compressed = Zstd.compress(input, cdict)
      cdict.close
      val ddict = new ZstdDictDecompress(dict)
      val decompressed = Zstd.decompress(compressed, ddict, size)
      ddict.close
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"round-trip compression/decompression in place with fast dict at level $level with legacy $legacy" in {
      val size = input.length
      val cdict = new ZstdDictCompress(dict, level)
      val compressed = new Array[Byte](size)
      val compressed_size = Zstd.compress(compressed, input, cdict)
      cdict.close
      val ddict = new ZstdDictDecompress(dict)
      val decompressed = new Array[Byte](size)
      Zstd.decompressFastDict(decompressed, 0, compressed, 0, compressed_size.toInt, ddict)
      ddict.close
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"round-trip compression/decompression ByteBuffers with fast dict at level $level with byReference $legacy" in {
      val byReference = legacy // Reuse the variance flag here.
      val size = input.length
      val inBuf = ByteBuffer.allocateDirect(size)
      inBuf.put(input)
      inBuf.flip()
      val cdict = new ZstdDictCompress(dictInDirectByteBuffer, level, byReference)
      val compressed = ByteBuffer.allocateDirect(Zstd.compressBound(size).toInt);
      Zstd.compress(compressed, inBuf, cdict)
      compressed.flip()
      cdict.close
      val ddict = new ZstdDictDecompress(dictInDirectByteBuffer, byReference)
      val decompressed = ByteBuffer.allocateDirect(size)
      Zstd.decompress(decompressed, compressed, ddict)
      decompressed.flip()
      ddict.close
      val out = new Array[Byte](decompressed.remaining)
      decompressed.get(out)
      assert(Zstd.getDictIdFromFrameBuffer(compressed) == Zstd.getDictIdFromDictDirect(dictInDirectByteBuffer))
      assert(input.toSeq == out.toSeq)
    }

    it should s"round-trip compression/decompression with byte[]/fast dict at level $level with legacy $legacy" in {
      val size = input.length
      val compressed = Zstd.compressUsingDict(input, dict, level)
      val ddict = new ZstdDictDecompress(dict)
      val decompressed = Zstd.decompress(compressed, ddict, size)
      ddict.close
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"round-trip compression/decompression with fast/byte[] dict at level $level with legacy $legacy" in {
      val size = input.length
      val cdict = new ZstdDictCompress(dict, 0, dict.size, level)
      val compressed = Zstd.compress(input, cdict)
      cdict.close
      val decompressed = Zstd.decompress(compressed, dict, size)
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"compress with a byte[] and decompress with a ByteBuffer using byte[] dict $level with legacy $legacy" in {
      val size = input.length
      val compressed = Zstd.compressUsingDict(input, dict, level)
      val compressedBuffer = ByteBuffer.allocateDirect(compressed.size)
      compressedBuffer.put(compressed)
      compressedBuffer.limit(compressedBuffer.position())
      compressedBuffer.flip()

      val decompressedBuffer = Zstd.decompress(compressedBuffer, dict, size)
      val decompressed = new Array[Byte](size)
      decompressedBuffer.get(decompressed)
      assert(Zstd.getDictIdFromFrameBuffer(compressedBuffer) == Zstd.getDictIdFromDict(dict))
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"compress with a byte[] and decompress with a ByteBuffer using fast dict $level with legacy $legacy" in {
      val size = input.length
      val cdict = new ZstdDictCompress(dict, 0, dict.size, level)
      val compressed = Zstd.compress(input, cdict)
      val compressedBuffer = ByteBuffer.allocateDirect(compressed.size)
      compressedBuffer.put(compressed)
      compressedBuffer.flip()
      cdict.close

      val ddict = new ZstdDictDecompress(dict)
      val decompressedBuffer = Zstd.decompress(compressedBuffer, ddict, size)
      val decompressed = new Array[Byte](size)
      decompressedBuffer.get(decompressed)
      ddict.close
      assert(Zstd.getDictIdFromFrameBuffer(compressedBuffer) == Zstd.getDictIdFromDict(dict))
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"compress with a ByteBuffer and decompress with a byte[] using fast dict $level with legacy $legacy" in {
      val size = input.length
      val cdict = new ZstdDictCompress(dict, 0, dict.size, level)
      val inputBuffer = ByteBuffer.allocateDirect(size)
      inputBuffer.put(input)
      inputBuffer.flip()
      val compressedBuffer: ByteBuffer = Zstd.compress(inputBuffer, cdict)
      val compressed = new Array[Byte](compressedBuffer.limit() - compressedBuffer.position())
      compressedBuffer.get(compressed)
      cdict.close
      val ddict = new ZstdDictDecompress(dict)
      val decompressed = Zstd.decompress(compressed, ddict, size)
      ddict.close
      assert(Zstd.getDictIdFromFrameBuffer(compressedBuffer) == Zstd.getDictIdFromDict(dict))
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"compress with a ByteBuffer and decompress with a byte[] using byte[] dict $level with legacy $legacy" in {
      val size = input.length
      val cdict = new ZstdDictCompress(dict, 0, dict.size, level)
      val inputBuffer = ByteBuffer.allocateDirect(size)
      inputBuffer.put(input)
      inputBuffer.flip()
      val compressedBuffer: ByteBuffer = Zstd.compress(inputBuffer, dict, level)
      val compressed = new Array[Byte](compressedBuffer.limit() - compressedBuffer.position())
      compressedBuffer.get(compressed)
      cdict.close
      val decompressed = Zstd.decompress(compressed, dict, size)
      assert(Zstd.getDictIdFromFrameBuffer(compressedBuffer) == Zstd.getDictIdFromDict(dict))
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"round-trip streaming compression/decompression with byte[] dict with legacy $legacy " in {
      val size  = input.length
      val os    = new ByteArrayOutputStream(Zstd.compressBound(size.toLong).toInt)
      val zos   = new ZstdOutputStream(os, 1)
      zos.setDict(dict)
      val block = 128 * 1024
      var ptr   = 0
      while (ptr < size) {
        val chunk = if (size - ptr > block) block else size - ptr
        zos.write(input, ptr, chunk)
        ptr += chunk
      }
      zos.flush
      zos.close
      val compressed = os.toByteArray
      // now decompress
      val is    = new ByteArrayInputStream(compressed)
      val zis   = new ZstdInputStream(is)
      zis.setDict(dict)
      val output= Array.fill[Byte](size)(0)
      ptr       = 0

      while (ptr < size) {
        val chunk = if (size - ptr > block) block else size - ptr
        zis.read(output, ptr, chunk)
        ptr += chunk
      }
      zis.close
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == output.toSeq)
    }

    it should s"round-trip streaming compression/decompression with fast dict with legacy $legacy " in {
      val size  = input.length
      val cdict = new ZstdDictCompress(dict, 0, dict.size, 1)
      val os    = new ByteArrayOutputStream(Zstd.compressBound(size.toLong).toInt)
      val zos   = new ZstdOutputStream(os, 1)
      zos.setDict(cdict)
      val block = 128 * 1024
      var ptr   = 0
      while (ptr < size) {
        val chunk = if (size - ptr > block) block else size - ptr
        zos.write(input, ptr, chunk)
        ptr += chunk
      }
      zos.close
      val compressed = os.toByteArray

      // now decompress
      val ddict = new ZstdDictDecompress(dict)
      val is    = new ByteArrayInputStream(compressed)
      val zis   = new ZstdInputStream(is)
      zis.setDict(ddict)
      val output= Array.fill[Byte](size)(0)
      ptr       = 0

      while (ptr < size) {
        val chunk = if (size - ptr > block) block else size - ptr
        zis.read(output, ptr, chunk)
        ptr += chunk
      }
      zis.close
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      assert(input.toSeq == output.toSeq)
    }

    it should s"round-trip streaming compression/decompression with multiple fast dicts with legacy $legacy " in {
      // given: compress using first one dictionary, then another
      val cdict = new ZstdDictCompress(dict, 0, dict.length, 1)
      val cdict2 = new ZstdDictCompress(dict2, 0, dict2.length, 1)

      val compressedWithDict1 = compressWithDict(cdict)
      val compressedWithDict2 = compressWithDict(cdict2)

      // when: decompress with the both dictionaries configured and multiple dict references enabled
      val ddict = new ZstdDictDecompress(dict)
      val ddict2 = new ZstdDictDecompress(dict2)

      val dicts = ddict::ddict2::Nil
      val uncompressed1 = uncompressWithMultipleDicts(compressedWithDict1, dicts)
      val uncompressed2 = uncompressWithMultipleDicts(compressedWithDict2, dicts)

      // then: both compressed inputs decompressed successfully
      assert(uncompressed1.toSeq == input.toSeq)
      assert(Zstd.getDictIdFromFrame(compressedWithDict1) == Zstd.getDictIdFromDict(dict))

      assert(uncompressed2.toSeq == input.toSeq)
      assert(Zstd.getDictIdFromFrame(compressedWithDict2) == Zstd.getDictIdFromDict(dict2))
    }

    it should s"round-trip streaming compression/decompression with multiple fast dicts with legacy $legacy and disabled multiple dict references" in {
      // given: compress using first one dictionary, then another
      val cdict = new ZstdDictCompress(dict, 0, dict.length, 1)
      val cdict2 = new ZstdDictCompress(dict2, 0, dict2.length, 1)

      val compressedWithDict1 = compressWithDict(cdict)
      val compressedWithDict2 = compressWithDict(cdict2)

      // when: decompress with the both dictionaries configured and multiple dict references disabled
      //       -> should be used only the second one
      val ddict = new ZstdDictDecompress(dict)
      val ddict2 = new ZstdDictDecompress(dict2)

      val dicts = ddict :: ddict2 :: Nil
      val uncompressed2 = uncompressWithMultipleDicts(compressedWithDict2, dicts, multipleDdicts = false)

      // then: decompression of compressed with the first dict should fail with dictionary mismatch,
      //       the second one should be decompressed successfully
      val caughtException = intercept[ZstdIOException] {
        uncompressWithMultipleDicts(compressedWithDict1, dicts, multipleDdicts = false)
      }
      assert(caughtException.getMessage == "Dictionary mismatch")

      assert(uncompressed2.toSeq == input.toSeq)
      assert(Zstd.getDictIdFromFrame(compressedWithDict2) == Zstd.getDictIdFromDict(dict2))
    }

    def compressWithDict(cdict: ZstdDictCompress): Array[Byte] = {
      val os = new ByteArrayOutputStream(Zstd.compressBound(input.length.toLong).toInt)
      Using(new ZstdOutputStream(os, 1)) { zos =>
        zos.setDict(cdict)
        zos.write(input)
      }
      os.toByteArray
    }

    def uncompressWithMultipleDicts(
      compressed: Array[Byte],
      dicts: List[ZstdDictDecompress],
      multipleDdicts: Boolean = true
    ): Array[Byte] = {
      Using.resources(
        new ZstdInputStream(new ByteArrayInputStream(compressed))
          .setRefMultipleDDicts(multipleDdicts),
        new ByteArrayOutputStream()
      ) { (zis, os) =>
        dicts.foreach(zis.setDict)

        zis.transferTo(os)
        os.toByteArray
      }
    }

    it should s"round-trip streaming ByteBuffer compression/decompression with byte[] dict with legacy $legacy" in {
      val size  = input.length
      val os    = ByteBuffer.allocateDirect(Zstd.compressBound(size.toLong).toInt)
      // compress
      val ib    = ByteBuffer.allocateDirect(size)
      ib.put(input)
      ib.flip

      val osw = new ZstdDirectBufferCompressingStream(os, 1)
      osw.setDict(dict)
      osw.compress(ib)
      osw.flush
      osw.close
      os.flip

      assert(Zstd.getDictIdFromFrameBuffer(os) == Zstd.getDictIdFromDict(dict))

      // now decompress
      val zis   = new ZstdDirectBufferDecompressingStream(os)
      zis.setDict(dict)
      val output= Array.fill[Byte](size)(0)
      val block = ByteBuffer.allocateDirect(128 * 1024)
      var offset = 0
      while (zis.hasRemaining) {
        block.clear()
        val read = zis.read(block)
        block.flip()
        block.get(output, offset, read)
        offset += read
      }
      zis.close
      assert(input.toSeq == output.toSeq)
    }

    it should s"round-trip streaming ByteBuffer compression/decompression with fast dict with legacy $legacy" in {
      val cdict = new ZstdDictCompress(dict, 0, dict.size, 1)
      val size  = input.length
      val os    = ByteBuffer.allocateDirect(Zstd.compressBound(size.toLong).toInt)

      // compress
      val ib    = ByteBuffer.allocateDirect(size)
      ib.put(input)
      ib.flip

      val osw = new ZstdDirectBufferCompressingStream(os, 1)
      osw.setDict(cdict)
      osw.compress(ib)
      osw.close
      os.flip

      assert(Zstd.getDictIdFromFrameBuffer(os) == Zstd.getDictIdFromDict(dict))

      // now decompress
      val zis   = new ZstdDirectBufferDecompressingStream(os)
      val ddict = new ZstdDictDecompress(dict)
      zis.setDict(ddict)
      val output= Array.fill[Byte](size)(0)
      val block = ByteBuffer.allocateDirect(128 * 1024)
      var offset = 0
      while (zis.hasRemaining) {
        block.clear()
        val read = zis.read(block)
        block.flip()
        block.get(output, offset, read)
        offset += read
      }
      zis.close
      assert(input.toSeq == output.toSeq)
    }

    it should s"keep a fast dict alive while it is used by a ZstdInputStream with legacy $legacy" in {
      val cdict = new ZstdDictCompress(dict, 0, dict.length, 1)
      val compressed = compressWithDict(cdict)
      cdict.close

      val ddict = new ZstdDictDecompress(dict)
      val zis   = new ZstdInputStreamNoFinalizer(new ByteArrayInputStream(compressed))
      zis.setDict(ddict)
      // the stream references the native DDict, so freeing it while the
      // stream is still open must be refused (use after free otherwise)
      intercept[IllegalStateException] {
        ddict.close
      }
      val output = readFully(zis)
      zis.close
      assert(input.toSeq == output.toSeq)
      // closing the stream releases the dict
      ddict.close
    }

    it should s"release the previous fast dict when a ZstdInputStream switches dicts with legacy $legacy" in {
      val cdict2 = new ZstdDictCompress(dict2, 0, dict2.length, 1)
      val compressed = compressWithDict(cdict2)
      cdict2.close

      val ddict  = new ZstdDictDecompress(dict)
      val ddict2 = new ZstdDictDecompress(dict2)
      val zis    = new ZstdInputStreamNoFinalizer(new ByteArrayInputStream(compressed))
      zis.setDict(ddict)
      zis.setDict(ddict2)
      // the first dict is no longer referenced by the stream
      ddict.close
      // the active one is still in use
      intercept[IllegalStateException] {
        ddict2.close
      }
      val output = readFully(zis)
      zis.close
      ddict2.close
      assert(input.toSeq == output.toSeq)
    }

    it should s"keep a fast dict alive while it is used by a ZstdOutputStream with legacy $legacy" in {
      val cdict = new ZstdDictCompress(dict, 0, dict.length, 1)
      val os    = new ByteArrayOutputStream()
      val zos   = new ZstdOutputStreamNoFinalizer(os, 1)
      zos.setDict(cdict)
      // the stream references the native CDict, so freeing it while the
      // stream is still open must be refused (use after free otherwise)
      intercept[IllegalStateException] {
        cdict.close
      }
      zos.write(input)
      zos.close
      // closing the stream releases the dict
      cdict.close
      val compressed = os.toByteArray
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))

      val ddict = new ZstdDictDecompress(dict)
      val decompressed = Zstd.decompress(compressed, ddict, input.length)
      ddict.close
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"release the previous fast dict when a ZstdOutputStream switches dicts with legacy $legacy" in {
      val cdict  = new ZstdDictCompress(dict, 0, dict.length, 1)
      val cdict2 = new ZstdDictCompress(dict2, 0, dict2.length, 1)
      val os     = new ByteArrayOutputStream()
      val zos    = new ZstdOutputStreamNoFinalizer(os, 1)
      zos.setDict(cdict)
      zos.setDict(cdict2)
      // the first dict is no longer referenced by the stream
      cdict.close
      // the active one is still in use
      intercept[IllegalStateException] {
        cdict2.close
      }
      zos.write(input)
      zos.close
      cdict2.close
      val compressed = os.toByteArray
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict2))

      val ddict2 = new ZstdDictDecompress(dict2)
      val decompressed = Zstd.decompress(compressed, ddict2, input.length)
      ddict2.close
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"keep a fast dict alive while it is loaded in a ZstdCompressCtx with legacy $legacy" in {
      val cdict = new ZstdDictCompress(dict, 0, dict.length, 1)
      val cctx  = new ZstdCompressCtx()
      cctx.loadDict(cdict)
      // the context references the native CDict, so freeing it while the
      // context is still open must be refused (use after free otherwise)
      intercept[IllegalStateException] {
        cdict.close
      }
      val compressed = cctx.compress(input)
      cctx.close
      // closing the context releases the dict
      cdict.close
      assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict))
      val decompressed = Zstd.decompress(compressed, dict, input.length)
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"release the fast dict when a ZstdCompressCtx loads another dict or is reset with legacy $legacy" in {
      val cdict  = new ZstdDictCompress(dict, 0, dict.length, 1)
      val cdict2 = new ZstdDictCompress(dict2, 0, dict2.length, 1)
      val cdict3 = new ZstdDictCompress(dict2, 0, dict2.length, 1)
      val cctx   = new ZstdCompressCtx()
      try {
        cctx.loadDict(cdict)
        cctx.loadDict(cdict2)
        // the first dict is no longer referenced by the context
        cdict.close
        // the active one is still in use
        intercept[IllegalStateException] {
          cdict2.close
        }
        val compressed = cctx.compress(input)
        assert(Zstd.getDictIdFromFrame(compressed) == Zstd.getDictIdFromDict(dict2))
        // loading a byte[] dict drops the reference to the fast dict
        cctx.loadDict(dict2)
        cdict2.close
        val compressed2 = cctx.compress(input)
        assert(Zstd.getDictIdFromFrame(compressed2) == Zstd.getDictIdFromDict(dict2))
        // as does resetting the context
        cctx.loadDict(cdict3)
        intercept[IllegalStateException] {
          cdict3.close
        }
        cctx.reset()
        cdict3.close
        val compressed3 = cctx.compress(input)
        assert(Zstd.getDictIdFromFrame(compressed3) == 0)
      } finally {
        cctx.close
      }
    }

    it should s"keep the loaded fast dict when a ZstdCompressCtx fails to load another one with legacy $legacy" in {
      val cdict  = new ZstdDictCompress(dict, 0, dict.length, 1)
      val cdict2 = new ZstdDictCompress(dict2, 0, dict2.length, 1)
      val cctx   = new ZstdCompressCtx()
      cctx.loadDict(cdict)
      // start a frame: the dictionary can not be changed in the middle of it
      val src = ByteBuffer.allocateDirect(1024)
      src.put(input, 0, 1024)
      src.flip()
      val dst = ByteBuffer.allocateDirect(Zstd.compressBound(1024).toInt)
      cctx.compressDirectByteBufferStream(dst, src, EndDirective.CONTINUE)
      intercept[ZstdException] {
        cctx.loadDict(cdict2)
      }
      // the dict that failed to load is not retained by the context
      cdict2.close
      // while the previously loaded one is still referenced
      intercept[IllegalStateException] {
        cdict.close
      }
      cctx.close
      cdict.close
    }

    it should s"keep a fast dict alive while it is loaded in a ZstdDecompressCtx with legacy $legacy" in {
      val compressed = Zstd.compressUsingDict(input, dict, 1)
      val ddict = new ZstdDictDecompress(dict)
      val dctx  = new ZstdDecompressCtx()
      dctx.loadDict(ddict)
      // the context references the native DDict, so freeing it while the
      // context is still open must be refused (use after free otherwise)
      intercept[IllegalStateException] {
        ddict.close
      }
      val decompressed = dctx.decompress(compressed, input.length)
      dctx.close
      // closing the context releases the dict
      ddict.close
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"release the fast dict when a ZstdDecompressCtx loads another dict or is reset with legacy $legacy" in {
      val compressed2 = Zstd.compressUsingDict(input, dict2, 1)
      val ddict  = new ZstdDictDecompress(dict)
      val ddict2 = new ZstdDictDecompress(dict2)
      val ddict3 = new ZstdDictDecompress(dict2)
      val dctx   = new ZstdDecompressCtx()
      try {
        dctx.loadDict(ddict)
        dctx.loadDict(ddict2)
        // the first dict is no longer referenced by the context
        ddict.close
        // the active one is still in use
        intercept[IllegalStateException] {
          ddict2.close
        }
        assert(input.toSeq == dctx.decompress(compressed2, input.length).toSeq)
        // loading a byte[] dict drops the reference to the fast dict
        dctx.loadDict(dict2)
        ddict2.close
        assert(input.toSeq == dctx.decompress(compressed2, input.length).toSeq)
        // as does resetting the context
        dctx.loadDict(ddict3)
        intercept[IllegalStateException] {
          ddict3.close
        }
        dctx.reset()
        ddict3.close
      } finally {
        dctx.close
      }
    }

    it should s"keep a fast dict alive while it is used by a ZstdDirectBufferCompressingStream with legacy $legacy" in {
      val cdict = new ZstdDictCompress(dict, 0, dict.length, 1)
      val size  = input.length
      val os    = ByteBuffer.allocateDirect(Zstd.compressBound(size.toLong).toInt)
      val ib    = ByteBuffer.allocateDirect(size)
      ib.put(input)
      ib.flip

      val osw = new ZstdDirectBufferCompressingStreamNoFinalizer(os, 1)
      osw.setDict(cdict)
      // the stream is going to use the native CDict, so freeing it must be refused
      intercept[IllegalStateException] {
        cdict.close
      }
      osw.compress(ib)
      // the initialized native stream references the CDict until it is closed
      intercept[IllegalStateException] {
        cdict.close
      }
      osw.close
      // closing the stream releases the dict
      cdict.close
      os.flip

      assert(Zstd.getDictIdFromFrameBuffer(os) == Zstd.getDictIdFromDict(dict))
      val compressed = new Array[Byte](os.remaining)
      os.get(compressed)
      val decompressed = Zstd.decompress(compressed, dict, size)
      assert(input.toSeq == decompressed.toSeq)
    }

    it should s"release the previous fast dict when a ZstdDirectBufferCompressingStream switches dicts with legacy $legacy" in {
      val cdict  = new ZstdDictCompress(dict, 0, dict.length, 1)
      val cdict2 = new ZstdDictCompress(dict2, 0, dict2.length, 1)
      val size   = input.length
      val os     = ByteBuffer.allocateDirect(Zstd.compressBound(size.toLong).toInt)
      val ib     = ByteBuffer.allocateDirect(size)
      ib.put(input)
      ib.flip

      val osw = new ZstdDirectBufferCompressingStreamNoFinalizer(os, 1)
      osw.setDict(cdict)
      osw.setDict(cdict2)
      // the first dict is no longer referenced by the stream
      cdict.close
      // the active one is still in use
      intercept[IllegalStateException] {
        cdict2.close
      }
      // replacing it with a byte[] dict releases it as well
      osw.setDict(dict2)
      cdict2.close
      osw.compress(ib)
      osw.close
      os.flip

      assert(Zstd.getDictIdFromFrameBuffer(os) == Zstd.getDictIdFromDict(dict2))
    }

    it should s"not let other threads use a ZstdDirectBufferCompressingStream while it compresses, flushes or closes with legacy $legacy" in {
      val cdict  = new ZstdDictCompress(dict, 0, dict.length, 1)
      val cdict2 = new ZstdDictCompress(dict2, 0, dict2.length, 1)
      val size   = input.length
      val os     = ByteBuffer.allocateDirect(Zstd.compressBound(size.toLong).toInt)
      // no room in the target at first, so compress calls flushBuffer right after
      // it initialized the native stream, while it is still in progress
      os.limit(0)
      val ib     = ByteBuffer.allocateDirect(size)
      ib.put(input)
      ib.flip

      // made from another thread each time flushBuffer runs, i.e. while compress,
      // flush or close is in progress on the stream
      var concurrentCall: ZstdDirectBufferCompressingStreamNoFinalizer => Unit = null
      var calls = Vector.empty[ConcurrentCall]
      val owner = Thread.currentThread()
      val osw = new ZstdDirectBufferCompressingStreamNoFinalizer(os, 1) {
        override protected def flushBuffer(toFlush: ByteBuffer): ByteBuffer = {
          if (Thread.currentThread() eq owner) {
            val stream = this
            val call   = concurrentCall
            calls = calls :+ new ConcurrentCall(() => call(stream))
          }
          toFlush.limit(toFlush.capacity)
          toFlush
        }
      }
      osw.setDict(cdict)
      // switching the dict while compress initializes the native stream with it releases
      // the dict in use (use after free once closed), it has to wait for compress instead
      // each concurrent call is let to complete before the next one on the stream
      concurrentCall = s => { s.setDict(cdict2); () }
      osw.compress(ib)
      calls.foreach(_.join())
      concurrentCall = s => { s.setDict(dict2); () }
      osw.flush()
      calls.foreach(_.join())
      concurrentCall = s => s.flush()
      osw.close()
      calls.foreach(_.join())

      assert(calls.size == 3)
      // every concurrent call waited for the one in progress on the stream to return
      assert(calls.map(_.stateWhileRunning) == Vector.fill(3)(Thread.State.BLOCKED))
      // and then found the stream initialized or closed
      assert(calls(0).error.isInstanceOf[IllegalStateException])
      assert(calls(1).error.isInstanceOf[IllegalStateException])
      assert(calls(2).error.isInstanceOf[IOException])
      // the stream released the dict it used and never referenced the other one
      cdict.close
      cdict2.close
      os.flip

      assert(Zstd.getDictIdFromFrameBuffer(os) == Zstd.getDictIdFromDict(dict))
      val compressed = new Array[Byte](os.remaining)
      os.get(compressed)
      assert(input.toSeq == Zstd.decompress(compressed, dict, size).toSeq)
    }

    it should s"not let other threads close a ZstdDirectBufferDecompressingStream while it reads with legacy $legacy" in {
      val compressed = Zstd.compressUsingDict(input, dict, 1)
      val src        = ByteBuffer.allocateDirect(compressed.length)
      src.put(compressed)
      src.flip

      val ddict = new ZstdDictDecompress(dict)
      var calls = Vector.empty[ConcurrentCall]
      val zis   = new ZstdDirectBufferDecompressingStreamNoFinalizer(src) {
        override protected def refill(toRefill: ByteBuffer): ByteBuffer = {
          // closing frees the native stream and releases the dict, it has to wait
          // for the read in progress to return instead of pulling them from under it
          if (calls.isEmpty) {
            val stream = this
            calls = calls :+ new ConcurrentCall(() => stream.close())
          }
          toRefill
        }
      }
      zis.setDict(ddict)
      val output = ByteBuffer.allocateDirect(input.length + 128 * 1024)
      while (calls.isEmpty && zis.hasRemaining) {
        zis.read(output)
      }
      calls.foreach(_.join())

      assert(calls.size == 1)
      assert(calls(0).stateWhileRunning == Thread.State.BLOCKED)
      assert(calls(0).error == null)
      // the read in progress completed before the stream got closed
      output.flip
      val decompressed = new Array[Byte](output.remaining)
      output.get(decompressed)
      assert(input.toSeq == decompressed.toSeq)
      assert(!zis.hasRemaining)
      intercept[IOException] {
        zis.read(output)
      }
      // closing the stream released the dict
      ddict.close
    }

    def decompressDirectBufferStream(zis: ZstdDirectBufferDecompressingStreamNoFinalizer): Array[Byte] = {
      val output = Array.fill[Byte](input.length)(0)
      val block  = ByteBuffer.allocateDirect(128 * 1024)
      var offset = 0
      while (zis.hasRemaining) {
        block.clear()
        val read = zis.read(block)
        block.flip()
        block.get(output, offset, read)
        offset += read
      }
      output
    }

    it should s"keep a fast dict alive while it is used by a ZstdDirectBufferDecompressingStream with legacy $legacy" in {
      val compressed = Zstd.compressUsingDict(input, dict, 1)
      val src        = ByteBuffer.allocateDirect(compressed.length)
      src.put(compressed)
      src.flip

      val ddict = new ZstdDictDecompress(dict)
      val zis   = new ZstdDirectBufferDecompressingStreamNoFinalizer(src)
      zis.setDict(ddict)
      // the stream references the native DDict, so freeing it while the
      // stream is still open must be refused (use after free otherwise)
      intercept[IllegalStateException] {
        ddict.close
      }
      val output = decompressDirectBufferStream(zis)
      zis.close
      // closing the stream releases the dict
      ddict.close
      assert(input.toSeq == output.toSeq)
    }

    it should s"release the previous fast dict when a ZstdDirectBufferDecompressingStream switches dicts with legacy $legacy" in {
      val compressed = Zstd.compressUsingDict(input, dict2, 1)
      val src        = ByteBuffer.allocateDirect(compressed.length)
      src.put(compressed)
      src.flip

      val ddict  = new ZstdDictDecompress(dict)
      val ddict2 = new ZstdDictDecompress(dict2)
      val zis    = new ZstdDirectBufferDecompressingStreamNoFinalizer(src)
      zis.setDict(ddict)
      zis.setDict(ddict2)
      // the first dict is no longer referenced by the stream
      ddict.close
      // the active one is still in use
      intercept[IllegalStateException] {
        ddict2.close
      }
      val output = decompressDirectBufferStream(zis)
      zis.close
      ddict2.close
      assert(input.toSeq == output.toSeq)
    }

    it should s"keep all fast dicts alive while a ZstdInputStream references multiple dicts with legacy $legacy" in {
      val cdict  = new ZstdDictCompress(dict, 0, dict.length, 1)
      val cdict2 = new ZstdDictCompress(dict2, 0, dict2.length, 1)
      val compressed = compressWithDict(cdict) ++ compressWithDict(cdict2)
      cdict.close
      cdict2.close

      val ddict  = new ZstdDictDecompress(dict)
      val ddict2 = new ZstdDictDecompress(dict2)
      val zis    = new ZstdInputStreamNoFinalizer(new ByteArrayInputStream(compressed))
      zis.setRefMultipleDDicts(true)
      zis.setDict(ddict)
      zis.setDict(ddict2)
      // the native stream references both DDicts, freeing any of them
      // while the stream is still open must be refused
      intercept[IllegalStateException] {
        ddict.close
      }
      intercept[IllegalStateException] {
        ddict2.close
      }
      // disabling multiple dict references does not drop the dicts registered
      // in the native stream, they are used again once re-enabled
      zis.setRefMultipleDDicts(false)
      intercept[IllegalStateException] {
        ddict.close
      }
      zis.setRefMultipleDDicts(true)
      val output = readFully(zis)
      zis.close
      // closing the stream releases all the dicts
      ddict.close
      ddict2.close
      assert((input ++ input).toSeq == output.toSeq)
    }

    it should s"release only a replaced single-mode dict in ZstdInputStream with legacy $legacy" in {
      val ddict = new ZstdDictDecompress(dict)
      val ddict2 = new ZstdDictDecompress(dict2)
      val zis = new ZstdInputStreamNoFinalizer(new ByteArrayInputStream(Zstd.compressUsingDict(input, dict, 1)))
      zis.setDict(ddict2)
      zis.setRefMultipleDDicts(true)
      zis.setDict(ddict)
      // ddict2 was replaced as the current dict and was never in the ddictSet
      ddict2.close()
      // ddict was loaded in multi-dict mode, so it stays in use after leaving it
      zis.setRefMultipleDDicts(false)
      intercept[IllegalStateException] {
        ddict.close()
      }
      zis.close()
      ddict.close()
    }
  }

  val boundsDict = input.slice(0, 16 * 1024)
  val invalidDictRanges = List(
    (boundsDict.length - 10, boundsDict.length),   // reads past the end of the array
    (-1, boundsDict.length),                       // negative offset reads before the array
    (-1024, 16),                                   // negative offset with a small length
    (0, -1),                                       // negative length
    (0, boundsDict.length + 1),                    // length larger than the array
    (1, Int.MaxValue),                             // overflowing offset + length
    (boundsDict.length + 1, 0),                    // offset past the end of the array
    (Int.MaxValue, 1)                              // overflowing offset
  )

  for ((offset, length) <- invalidDictRanges) {
    "ZstdDictCompress" should s"reject out of bounds dictionary range offset=$offset length=$length" in {
      intercept[IllegalArgumentException] {
        new ZstdDictCompress(boundsDict, offset, length, 1)
      }
    }

    "ZstdDictDecompress" should s"reject out of bounds dictionary range offset=$offset length=$length" in {
      intercept[IllegalArgumentException] {
        new ZstdDictDecompress(boundsDict, offset, length)
      }
    }
  }

  "ZstdDict" should "round-trip with a dictionary at an offset filling the rest of the buffer" in {
    val prefix = 7
    val buffer = Array.fill[Byte](prefix)(0) ++ boundsDict
    val cdict = new ZstdDictCompress(buffer, prefix, buffer.length - prefix, 1)
    val compressed = Zstd.compress(input, cdict)
    cdict.close
    val ddict = new ZstdDictDecompress(buffer, prefix, buffer.length - prefix)
    val decompressed = Zstd.decompress(compressed, ddict, input.length)
    ddict.close
    assert(input.toSeq == decompressed.toSeq)
  }

  val trainSampleSize = 1024
  val trainSamplesCount = 512

  def directTrainingSamples(): ByteBuffer = {
    val samples = ByteBuffer.allocateDirect(trainSampleSize * trainSamplesCount)
    samples.put(input, 0, samples.capacity)
    samples.flip()
    samples
  }

  for (legacy <- legacyS) {
    "Zstd" should s"train a dict from sample sizes filling the direct samples buffer with legacy $legacy" in {
      val samples = directTrainingSamples()
      val sizes = Array.fill(trainSamplesCount)(trainSampleSize)
      val dictBuffer = ByteBuffer.allocateDirect(32 * trainSamplesCount)
      val result = Zstd.trainFromBufferDirect(samples, sizes, dictBuffer, legacy)
      assert(!Zstd.isError(result))
      assert(result > 0)
    }

    it should s"reject sample sizes reading past the direct samples buffer with legacy $legacy" in {
      // the samples buffer is a small view on a larger allocation holding valid training data,
      // without the capacity check the trainer reads past the end of the view and builds a dict
      val backing = directTrainingSamples()
      backing.limit(trainSampleSize)
      val samples = backing.slice()
      assert(samples.capacity == trainSampleSize)
      val sizes = Array.fill(trainSamplesCount)(trainSampleSize)
      val dictBuffer = ByteBuffer.allocateDirect(32 * trainSamplesCount)
      val result = Zstd.trainFromBufferDirect(samples, sizes, dictBuffer, legacy)
      assert(Zstd.isError(result))
    }

    it should s"reject negative sample sizes with legacy $legacy" in {
      val samples = directTrainingSamples()
      val sizes = Array.fill(trainSamplesCount)(trainSampleSize)
      sizes(0) = 3 * trainSampleSize
      sizes(1) = -trainSampleSize
      // the total still matches the buffer capacity, only the negative size is invalid
      assert(sizes.sum == samples.capacity)
      val dictBuffer = ByteBuffer.allocateDirect(32 * trainSamplesCount)
      val result = Zstd.trainFromBufferDirect(samples, sizes, dictBuffer, legacy)
      assert(Zstd.isError(result))
    }

    it should s"reject sample sizes whose total overflows 32 bits with legacy $legacy" in {
      val samples = directTrainingSamples()
      val sizes = Array.fill(trainSamplesCount)(0)
      // 2 * Int.MaxValue + 2 == 2^32, which wraps around to 0 in a 32-bit size_t
      sizes(0) = Int.MaxValue
      sizes(1) = Int.MaxValue
      sizes(2) = 2
      val dictBuffer = ByteBuffer.allocateDirect(32 * trainSamplesCount)
      val result = Zstd.trainFromBufferDirect(samples, sizes, dictBuffer, legacy)
      assert(Zstd.isError(result))
    }

    it should s"reject non-direct samples or dict buffers with legacy $legacy" in {
      val sizes = Array.fill(trainSamplesCount)(trainSampleSize)
      val heapSamples = ByteBuffer.allocate(trainSampleSize * trainSamplesCount)
      heapSamples.put(input, 0, heapSamples.capacity)
      heapSamples.flip()
      val heapResult = Zstd.trainFromBufferDirect(heapSamples, sizes, ByteBuffer.allocateDirect(32 * trainSamplesCount), legacy)
      assert(Zstd.isError(heapResult))
      val heapDictResult = Zstd.trainFromBufferDirect(directTrainingSamples(), sizes, ByteBuffer.allocate(32 * trainSamplesCount), legacy)
      assert(Zstd.isError(heapDictResult))
    }
  }

  val ctxRaceDict = train(false, 512)

  def directCopy(array: Array[Byte]): ByteBuffer = {
    val bb = ByteBuffer.allocateDirect(array.length)
    bb.put(array)
    bb.flip()
    bb
  }

  // CVE-2026-150713/CVE-2026-150715: every context operation must hold the context monitor, so it cannot
  // interleave with another operation or with close() on a different thread
  val concurrentCompressCtxCalls: List[(String, ZstdCompressCtx => Any)] = List(
    "setLevel"            -> (_.setLevel(3)),
    "setChecksum"         -> (_.setChecksum(true)),
    "setWorkers"          -> (_.setWorkers(0)),
    "setPledgedSrcSize"   -> (_.setPledgedSrcSize(16)),
    "getFrameProgression" -> (_.getFrameProgression()),
    "loadDict(byte[])"    -> (_.loadDict(ctxRaceDict)),
    "compress"            -> (_.compress(input)),
    "compressDirectByteBufferStream" -> (c => c.compressDirectByteBufferStream(
      ByteBuffer.allocateDirect(Zstd.compressBound(input.length).toInt), directCopy(input), EndDirective.END)),
    "reset"               -> (_.reset()),
    "close"               -> (_.close())
  )

  for ((name, call) <- concurrentCompressCtxCalls) {
    "ZstdCompressCtx" should s"serialize $name with other context operations" in {
      val ctx = new ZstdCompressCtx()
      var other: ConcurrentCall = null
      ctx.synchronized {
        other = new ConcurrentCall(() => { call(ctx); () })
      }
      other.join()
      assert(other.stateWhileRunning == Thread.State.BLOCKED, s"$name ran without holding the context monitor")
      assert(other.error == null)
      ctx.close()
    }
  }

  val concurrentDecompressCtxCalls: List[(String, ZstdDecompressCtx => Any)] = List(
    "setMagicless"     -> (_.setMagicless(false)),
    "loadDict(byte[])" -> (_.loadDict(ctxRaceDict)),
    "decompress"       -> (_.decompress(Zstd.compress(input, 1), input.length)),
    "decompressDirectByteBufferStream" -> (d => d.decompressDirectByteBufferStream(
      ByteBuffer.allocateDirect(input.length), directCopy(Zstd.compress(input, 1)))),
    "reset"            -> (_.reset()),
    "close"            -> (_.close())
  )

  for ((name, call) <- concurrentDecompressCtxCalls) {
    "ZstdDecompressCtx" should s"serialize $name with other context operations" in {
      val ctx = new ZstdDecompressCtx()
      var other: ConcurrentCall = null
      ctx.synchronized {
        other = new ConcurrentCall(() => { call(ctx); () })
      }
      other.join()
      assert(other.stateWhileRunning == Thread.State.BLOCKED, s"$name ran without holding the context monitor")
      assert(other.error == null)
      ctx.close()
    }
  }

  "ZstdCompressCtx" should "release its shared lock when loading a closed dictionary fails" in {
    val cdict = new ZstdDictCompress(ctxRaceDict, 1)
    cdict.close()
    val ctx = new ZstdCompressCtx()
    intercept[IllegalStateException] { ctx.loadDict(cdict) }
    // the context is not left marked as in use
    ctx.close()
  }

  "ZstdDecompressCtx" should "release its shared lock when loading a closed dictionary fails" in {
    val ddict = new ZstdDictDecompress(ctxRaceDict)
    ddict.close()
    val ctx = new ZstdDecompressCtx()
    intercept[IllegalStateException] { ctx.loadDict(ddict) }
    // the context is not left marked as in use
    ctx.close()
  }
}
