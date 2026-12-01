from reports.export import operational_summary

def create_pdf(summary, destination):
    try:
        from reportlab.lib.pagesizes import letter
        from reportlab.pdfgen import canvas
    except ImportError as exc: raise RuntimeError('Install reportlab to generate PDF reports') from exc
    c=canvas.Canvas(str(destination),pagesize=letter); c.drawString(54,740,'Hospital Capacity and Appointment Bottleneck Analysis'); c.drawString(54,700,summary[:115]); c.save()
