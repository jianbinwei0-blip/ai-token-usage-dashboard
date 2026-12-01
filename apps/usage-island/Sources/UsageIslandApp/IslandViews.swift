import SwiftUI
import UsageIslandCore

enum IslandPalette {
    static let surface = Color(red: 21/255, green: 24/255, blue: 29/255)
    static let text = Color(red: 227/255, green: 231/255, blue: 237/255)
    static let caption = Color(red: 142/255, green: 172/255, blue: 204/255)
    static let positive = Color(red: 164/255, green: 210/255, blue: 183/255)
    static let warning = Color(red: 231/255, green: 189/255, blue: 123/255)
    static let error = Color(red: 243/255, green: 154/255, blue: 150/255)
    static let separator = Color(red: 42/255, green: 48/255, blue: 56/255)
    static let valueFont = Font.custom("JetBrainsMono-Regular", size: 13)

    static func tone(_ tone: String) -> Color {
        switch tone {
        case "positive": return positive
        case "warning": return warning
        case "error": return error
        default: return text
        }
    }
}

private extension View {
    /// Layout-only click targets for the opt-in native smoke check. These do not
    /// install gestures, receive clicks or create extra views in normal use.
    @ViewBuilder
    func detailClickTarget(_ identifier: String, model: MetricsModel) -> some View {
        if model.detailClickTargets != nil {
            accessibilityIdentifier(identifier)
                .onGeometryChange(for: CGRect.self, of: { $0.frame(in: .global) }) { frame in
                    model.detailClickTargets?[identifier] = frame
                }
        } else {
            accessibilityIdentifier(identifier)
        }
    }
}

struct IslandRootView: View {
    @ObservedObject var model: MetricsModel

    var body: some View {
        ExpandedUsageView(model: model)
            .foregroundStyle(IslandPalette.text)
            .preferredColorScheme(.dark)
            .onExitCommand(perform: model.collapse)
    }
}

struct NotchSummaryView: View {
    @ObservedObject var model: MetricsModel
    let leading: Bool

    var body: some View {
        Button(action: model.toggleDetails) {
            HStack(spacing: 6) {
                if leading && model.needsAttention {
                    Image(systemName: "exclamationmark.circle")
                        .foregroundStyle(IslandPalette.warning)
                }
                Text(leading ? "Today" : "Week left")
                    .foregroundStyle(IslandPalette.caption)
                    .font(.system(size: 11))
                Text(leading ? model.today : model.weekly)
                    .font(IslandPalette.valueFont)
                    .foregroundStyle(leading ? IslandPalette.text :
                        IslandPalette.tone(model.quotaIsStale ? "warning" : model.snapshot?.field("weekly")?.tone ?? "text"))
                if !leading, let outlook = model.weeklyOutlook, let status = outlook.shortStatus {
                    Text(status)
                        .font(.system(size: 11))
                        .foregroundStyle(IslandPalette.tone(outlook.tone))
                }
            }
            .padding(.horizontal, 4)
            .frame(minHeight: 24)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .detailClickTarget(leading ? "usage-summary-leading" : "usage-summary-trailing", model: model)
        .accessibilityLabel(summaryLabel)
        .help("Show usage details (\(GlobalShortcut.displayName))")
        .preferredColorScheme(.dark)
    }

    private var summaryLabel: String {
        if leading { return "Show usage details. Today \(model.today) tokens. \(model.status)." }
        let outlook = model.weeklyOutlook?.shortStatus.map { " Weekly outlook: \($0)." } ?? ""
        return "Show usage details. Weekly \(model.weekly) remaining.\(outlook) \(model.status)."
    }
}

struct ExpandedUsageView: View {
    @ObservedObject var model: MetricsModel

    private var subscriptionFields: [MetricField] {
        model.snapshot?.fields.filter { ["weekly", "reset"].contains($0.key) } ?? []
    }
    private var usageFields: [MetricField] {
        model.snapshot?.fields.filter { ["today", "month", "cost"].contains($0.key) } ?? []
    }
    private var extras: [MetricField] {
        model.snapshot?.fields.filter { $0.key.hasPrefix("extra") } ?? []
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 16) {
            header
            if let message = model.detailMessage {
                Text(message)
                    .font(.system(size: 12))
                    .foregroundStyle(IslandPalette.warning)
                    .fixedSize(horizontal: false, vertical: true)
                    .accessibilityLabel(message)
            }

            if let plan = model.snapshot?.field("plan"), plan.value != "AI" {
                VStack(alignment: .leading, spacing: 10) {
                    HStack {
                        Text(plan.value.replacingOccurrences(of: " stale", with: ""))
                            .font(.system(size: 13, weight: .semibold))
                            .foregroundStyle(IslandPalette.positive)
                        Spacer()
                        if model.quotaIsStale {
                            Text("Quota stale").font(.system(size: 11))
                                .foregroundStyle(IslandPalette.warning)
                        }
                    }
                    ForEach(subscriptionFields) { field in
                        metricRow(field, stale: model.quotaIsStale)
                    }
                    if let outlook = model.weeklyOutlook {
                        VStack(alignment: .leading, spacing: 4) {
                            metricRow(key: "weekly-outlook", caption: "Weekly outlook",
                                      value: outlook.value ?? "Learning pace", tone: outlook.tone)
                            Text(outlook.explanation)
                                .font(.system(size: 11))
                                .foregroundStyle(IslandPalette.caption)
                        }
                    }
                    if let credits = model.snapshot?.field("credits") {
                        metricRow(credits, stale: model.quotaIsStale)
                    }
                    ForEach(extras) { field in
                        metricRow(field)
                    }
                    if let resetCredits = model.snapshot?.resetCredits {
                        ResetCreditsView(info: resetCredits, stale: model.quotaIsStale || model.health == "error", now: model.now)
                    }
                }
                separator
            } else if !extras.isEmpty {
                ForEach(extras) { metricRow($0) }
                separator
            }

            if usageFields.isEmpty {
                VStack(alignment: .leading, spacing: 6) {
                    Text(model.isLoading ? "Reading your existing usage cache…" : "Token totals unavailable")
                        .font(.system(size: 13))
                    Text("No replacement values are estimated.")
                        .font(.system(size: 12)).foregroundStyle(IslandPalette.caption)
                }
            } else {
                VStack(alignment: .leading, spacing: 10) {
                    ForEach(usageFields) { metricRow($0) }
                }
            }

            VStack(alignment: .leading, spacing: 5) {
                Text("Estimated cost is a usage valuation, not an additional subscription charge.")
                if let explanation = model.snapshot?.costExplanation {
                    DisclosureGroup("Cost sources") {
                        Text(explanation).textSelection(.enabled)
                    }
                }
                if model.snapshot?.pricingComplete == false && !usageFields.isEmpty {
                    Text("* Some usage has no configured price; the estimate is incomplete.")
                        .foregroundStyle(IslandPalette.warning)
                }
            }
            .font(.system(size: 11))
            .foregroundStyle(IslandPalette.caption)
            .fixedSize(horizontal: false, vertical: true)

            separator

            VStack(spacing: 10) {
                HStack {
                    Text("Collected").foregroundStyle(IslandPalette.caption)
                    Spacer()
                    Text(model.lastCollected).monospacedDigit()
                }
                .font(.system(size: 11))
                HStack(spacing: 20) {
                    resource("RAM", value: model.resources.ram)
                    resource("Disk", value: model.resources.disk)
                    Spacer(minLength: 0)
                    Text("Every 5 min").font(.system(size: 11))
                        .foregroundStyle(IslandPalette.caption)
                        .help("AI collection is cached on five-minute boundaries. RAM refreshes every ten seconds.")
                }
                if let refresh = model.snapshot?.field("refresh") {
                    Text("Collection → next scheduled: " + refresh.value)
                        .font(.system(size: 11)).monospacedDigit()
                        .foregroundStyle(IslandPalette.caption)
                        .frame(maxWidth: .infinity, alignment: .leading)
                }
            }

            HStack(spacing: 8) {
                Button(action: { Task { await model.refresh() } }) {
                    Label(model.isRefreshing ? "Refreshing…" : "Refresh", systemImage: "arrow.clockwise")
                }
                .disabled(model.isRefreshing)
                .detailClickTarget("usage-details-refresh", model: model)
                .help("Refresh the view using the existing five-minute collection cache.")
                Button("Dashboard", action: model.openDashboard)
                    .detailClickTarget("usage-details-dashboard", model: model)
                    .help("Open the existing local usage dashboard.")
                Spacer()
                Button(action: model.openMenu) {
                    Image(systemName: "ellipsis")
                        .frame(width: 20)
                }
                .accessibilityLabel("More options")
                .detailClickTarget("usage-details-menu", model: model)
                .help("More options")
            }
            .controlSize(.small)
            .buttonStyle(.bordered)
            .font(.system(size: 12))
            .tint(IslandPalette.caption)

            Text(model.sourceDescription)
                .font(.system(size: 10))
                .foregroundStyle(IslandPalette.caption)
                .fixedSize(horizontal: false, vertical: true)
        }
        .frame(width: 400)
        .padding(.horizontal, 6)
        .padding(.vertical, 4)
        // Child buttons retain their own actions; only unhandled taps collapse.
        .contentShape(Rectangle())
        .onTapGesture(perform: model.collapse)
        .transaction { transaction in
            // Values are status, not a ticker. Do not animate refreshes.
            transaction.animation = nil
        }
    }

    private var header: some View {
        HStack(alignment: .top) {
            VStack(alignment: .leading, spacing: 5) {
                Text("AI usage").font(.system(size: 16, weight: .semibold))
                    .detailClickTarget("usage-details-title", model: model)
                Label(model.status, systemImage: model.needsAttention ? "exclamationmark.circle" : "circle.fill")
                    .font(.system(size: 11))
                    .foregroundStyle(model.needsAttention ? IslandPalette.warning : IslandPalette.caption)
            }
            Spacer()
            Button(action: model.collapse) {
                Image(systemName: "chevron.up")
                    .font(.system(size: 12, weight: .semibold))
                    .frame(width: 26, height: 26)
                    .contentShape(Rectangle())
            }
            .buttonStyle(.plain)
            .foregroundStyle(IslandPalette.caption)
            .accessibilityLabel("Collapse usage details")
            .detailClickTarget("usage-details-collapse", model: model)
            .help("Collapse (click details or Escape)")
        }
    }

    private var separator: some View {
        Rectangle().fill(IslandPalette.separator).frame(height: 1)
    }

    private func metricRow(_ field: MetricField, stale: Bool = false) -> some View {
        let caption = field.key == "cost" ? "Estimated MTD cost" : field.key == "reset" ? "Weekly reset" : field.caption
        return metricRow(key: field.key, caption: caption, value: field.value, tone: stale ? "warning" : field.tone)
    }

    private func metricRow(key: String, caption: String, value: String, tone: String) -> some View {
        HStack(alignment: .firstTextBaseline, spacing: 16) {
            Text(caption).font(.system(size: 12)).foregroundStyle(IslandPalette.caption)
            Spacer(minLength: 8)
            Text(value)
                .font(IslandPalette.valueFont)
                .monospacedDigit()
                .foregroundStyle(IslandPalette.tone(tone))
                .multilineTextAlignment(.trailing)
                .fixedSize(horizontal: false, vertical: true)
        }
        .accessibilityElement(children: .combine)
        .detailClickTarget("usage-details-metric-\(key)", model: model)
    }

    private func resource(_ label: String, value: String) -> some View {
        HStack(spacing: 6) {
            Text(label).foregroundStyle(IslandPalette.caption).font(.system(size: 11))
            Text(value).font(IslandPalette.valueFont).monospacedDigit()
        }
        .accessibilityElement(children: .combine)
    }
}
