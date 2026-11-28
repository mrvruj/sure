class PlaidAccount::Investments::HoldingsProcessor
  def initialize(plaid_account, security_resolver:, currency: nil)
    @plaid_account = plaid_account
    @security_resolver = security_resolver
    @currency = currency
  end

  def process
    # Every holding of one sync goes on one date, the snapshot's, whatever its
    # own price date: the quantities are all as of this sync, and the readers
    # of current holdings take the provider rows on a single date.
    snapshot_date = plaid_account.holdings_snapshot_date
    capture_unparseable_price_dates(snapshot_date)

    # Read before this sync writes over them (see #settle_unwritten).
    prior = prior_positions(snapshot_date)

    # One transaction for every write of the sync, so a failure part way
    # through, as in a settle, leaves the last snapshot as it was:
    # PlaidAccount::Processor#process_investments logs the error and carries
    # on with the rest of the sync. A savepoint when the caller already holds
    # a transaction, so the rollback still happens there.
    Holding.transaction(requires_new: true) do
      write_snapshot(prior, snapshot_date)
    end
  end

  private
    attr_reader :plaid_account, :security_resolver

    def write_snapshot(prior, snapshot_date)
      reported = Set.new
      written_keys = Set.new
      unresolved = false

      written = holdings.filter_map do |plaid_holding|
        resolved_security_result = security_resolver.resolve(plaid_security_id: plaid_holding["security_id"])
        security = resolved_security_result.security

        if security.nil?
          # Brokerage cash is the account's cash balance, not a position.
          unresolved = true unless resolved_security_result.brokerage_cash?
          next
        end

        # Reported even if the row is skipped below, so it is never closed.
        reported << security.id

        # Parse quantity and price into BigDecimal for proper arithmetic
        quantity_bd = parse_decimal(plaid_holding["quantity"])
        price_bd = parse_decimal(plaid_holding["institution_price"])

        # Skip if essential values are missing
        next if quantity_bd.nil? || price_bd.nil?

        # Compute amount using BigDecimal arithmetic to avoid floating point drift
        amount_bd = quantity_bd * price_bd

        written_keys << security.id
        import_adapter.import_holding(
          security: security,
          quantity: quantity_bd,
          amount: amount_bd,
          currency: plaid_holding["iso_currency_code"] || @currency || account.currency,
          date: snapshot_date,
          price: price_bd,
          account_provider_id: plaid_account.account_provider&.id,
          source: "plaid",
          delete_future_holdings: false  # Plaid doesn't allow holdings deletion
        )
      end

      # A payload that holds positions but wrote none of them says nothing
      # usable about what is held, so the snapshot it would replace stays.
      return if written.empty? && (reported.any? || unresolved)

      settled = settle_unwritten(prior, snapshot_date, written, written_keys, reported: reported, unresolved: unresolved)
      retire_rows_after(snapshot_date) if written.any? || settled
    end

    # Plaid's rows that the readers of current holdings take now, on its
    # newest date, and those already on the snapshot's date, which a sync
    # dated before the last one goes back to: { provider security id => rows,
    # newest first }. A remapped row keeps the security Plaid reported as its
    # provider security.
    def prior_positions(snapshot_date)
      account_provider_id = plaid_account.account_provider&.id
      return {} if account_provider_id.nil?

      own = Holding.where(account_provider_id: account_provider_id)
      newest = own.maximum(:date)
      return {} if newest.nil?

      own.where(date: [ newest, snapshot_date ].uniq)
        .includes(:security, :provider_security)
        .order(date: :desc, id: :asc)
        .group_by { |holding| holding.provider_security_id || holding.security_id }
    end

    # The readers of current holdings take Plaid's rows on its newest date
    # only, so each prior position this sync did not write is settled on the
    # snapshot's date. Plaid sends no row for a position the account no longer
    # holds, so one missing from the payload is set to zero there, at its last
    # price. One the payload reports but whose row was skipped for a missing
    # quantity or price is still held: its row on the snapshot's date stands,
    # or its last row is carried onto that date. A holding whose security
    # cannot be resolved could be any position, so then nothing is closed and
    # every prior position is kept the same way. A fetch that fails stores no
    # payload (PlaidItem::Importer), so an empty list, or one with only
    # brokerage cash, is Plaid reporting no positions. Returns whether it wrote
    # anything.
    #
    # A position already at zero is written again on each later date: Plaid's
    # older dates are read as setting only what they hold (see
    # Holding::ReverseCalculator::PER_POSITION_DATED_PROVIDERS), so without a
    # zero there, a later sync reporting the position again carried its count
    # back over that date. The zero row takes the place of the zero row the
    # reverse calculator writes on every day for a security its provider has
    # dropped, so it adds none to the table.
    def settle_unwritten(prior, snapshot_date, written, written_keys, reported:, unresolved:)
      written_ids = written.map(&:id).to_set

      prior.count do |key, rows|
        next false if written_keys.include?(key) || rows.any? { |row| written_ids.include?(row.id) }

        last = rows.first
        held = unresolved || reported.include?(key)
        next false if last.date == snapshot_date && (held || last.qty.zero?)

        if held
          write_position(last, snapshot_date, quantity: last.qty, amount: last.amount)
        else
          write_position(last, snapshot_date, quantity: 0, amount: 0)
        end
      end.positive?
    end

    # Writes `holding`'s position on `date` as Plaid's row, and returns
    # whether it did.
    #
    # The import adapter finds a row given no external_id by security, date
    # and currency, whichever provider wrote it, and a table allows one row
    # per security, date and currency. On the holding's own date the row it
    # finds is the holding itself. On another date, a row there of another
    # provider would be zeroed and taken over as Plaid's, so the position is
    # not written: that row stands for the security on that date, and Plaid
    # cannot have one of its own beside it. Its latest snapshot has no row
    # for the security, which the readers of current holdings and
    # Holding::ReverseCalculator take as Plaid not holding it, the same as a
    # zero. Both securities are checked, as a remap carried onto the date
    # lands on the chosen one. Rows without a provider are calculated ones,
    # which the adapter adopts as before.
    def write_position(holding, date, quantity:, amount:)
      security = holding.provider_security || holding.security
      return false if holding.date != date && held_by_another_provider?(holding, [ security, holding.security ].uniq, date)

      import_adapter.import_holding(
        security: security,
        quantity: quantity,
        amount: amount,
        currency: holding.currency,
        date: date,
        price: holding.price,
        account_provider_id: holding.account_provider_id,
        source: "plaid",
        delete_future_holdings: false
      )
      true
    end

    def held_by_another_provider?(holding, securities, date)
      account.holdings
        .where(security: securities, date: date, currency: holding.currency)
        .where.not(account_provider_id: [ nil, holding.account_provider_id ])
        .exists?
    end

    # A snapshot can be dated before the last one (that sync had no usable
    # price date and landed on today). Plaid's own rows after it would stay the
    # newest provider date and hide this snapshot, so they go once it is
    # written. A correction the user made on one moves to the snapshot row
    # first, oldest row first so the latest wins. Other providers' rows, and
    # rows with no provider, are kept.
    def retire_rows_after(snapshot_date)
      account_provider_id = plaid_account.account_provider&.id
      return if account_provider_id.nil?

      # Read through the provider link, so a sync with no holdings to write
      # leaves plaid_account.current_account unloaded, as it was, for the
      # balance anchor the processor sets after this runs.
      later = Holding.where(account_provider_id: account_provider_id).where("date > ?", snapshot_date)
      later.where("security_locked OR cost_basis_locked").order(:date, :id).each do |holding|
        import_adapter.carry_corrections_back(from: holding, date: snapshot_date)
      end
      later.delete_all
    end

    # A price date that cannot be read is left out of the snapshot date, and
    # with nothing else usable the sync lands on today. Recorded once per sync,
    # where support can see why.
    def capture_unparseable_price_dates(snapshot_date)
      unparseable = plaid_account.unparseable_holding_price_dates
      return if unparseable.empty?

      DebugLogEntry.capture(
        category: "provider_sync",
        level: "warn",
        message: "Plaid holdings carried unparseable price dates; they were left out of the snapshot date",
        source: self.class.name,
        provider_key: "plaid",
        family: account&.family,
        account: account,
        account_provider: plaid_account.account_provider,
        metadata: { unparseable_dates: unparseable.first(5).map(&:to_s), count: unparseable.size, snapshot_date: snapshot_date.iso8601 }
      )
    end

    def import_adapter
      @import_adapter ||= Account::ProviderImportAdapter.new(account)
    end

    def account
      plaid_account.current_account
    end

    def holdings
      plaid_account.raw_holdings_payload&.[]("holdings") || []
    end

    def parse_decimal(value)
      return nil if value.nil?

      case value
      when BigDecimal
        value
      when String
        BigDecimal(value)
      when Numeric
        BigDecimal(value.to_s)
      else
        nil
      end
    rescue ArgumentError => e
      Rails.logger.error("Failed to parse Plaid holding decimal value: #{value.inspect} - #{e.message}")
      nil
    end
end
