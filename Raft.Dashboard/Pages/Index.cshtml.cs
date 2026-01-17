using Microsoft.AspNetCore.Mvc.RazorPages;

namespace Raft.Dashboard.Pages;

/// <summary>
/// The overview page. It renders an empty shell and lets the browser poll <c>/api/cluster</c>,
/// because a server rendered page would be a snapshot of a cluster whose whole interest is that it
/// changes several times a second.
/// </summary>
public sealed class IndexModel : PageModel
{
    /// <summary>Nothing to do on the server: the page fills itself in.</summary>
    public void OnGet()
    {
    }
}
