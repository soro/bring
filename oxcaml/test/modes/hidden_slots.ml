let obtain_storage (reader : Raw_messages.Spsc.reader) =
  Bring.Spsc_queue.For_generated.reader_slots reader
